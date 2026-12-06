use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use contracts::{PostizIntegration, PostizPost, PostizPostsQuery, PostizSlotCollision, PostizSlotOut, PostizSyncIn, PostizSyncOut};
use serde_json::{Value, json};

use crate::ports::{PortError, PostizDataSource, RemotePostizIntegration};
use crate::{Actor, DResult, DomainError, Hub, OPERATOR, audit, conflict, decode, invalid};

const SLOT_COLLISION_WINDOW: Duration = Duration::minutes(30);
const MAX_SYNC_ATTEMPTS: usize = 4;

fn source(hub: &Hub) -> DResult<&dyn PostizDataSource> {
    hub.postiz_data
        .as_deref()
        .ok_or_else(|| DomainError::Unavailable { code: "postiz_disabled", message: "Postiz data access is not configured".into() })
}

fn remote_error(error: PortError) -> DomainError {
    let message = match error {
        PortError::Rejected { status, .. } => format!("Postiz read failed with HTTP {status}"),
        PortError::NotFound => "Postiz resource was not found".into(),
        PortError::Unreachable(_) => "Could not reach Postiz".into(),
        _ => "Could not read a valid response from Postiz".into(),
    };
    DomainError::Unavailable { code: "postiz_unavailable", message }
}

async fn read_generation<'e, E: sqlx::PgExecutor<'e>>(executor: E) -> DResult<i64> {
    Ok(sqlx::query_scalar("select generation from postiz_sync_state where singleton = true").fetch_optional(executor).await?.unwrap_or(0))
}

async fn bump_generation(tx: &mut sqlx::PgConnection, next_gen: i64, synced_at: DateTime<Utc>) -> DResult<()> {
    sqlx::query(
        "insert into postiz_sync_state (singleton, generation, integrations_synced_at) values (true, $1, $2)
         on conflict (singleton) do update set generation = excluded.generation, integrations_synced_at = excluded.integrations_synced_at",
    )
    .bind(next_gen)
    .bind(synced_at)
    .execute(tx)
    .await?;
    Ok(())
}

pub async fn sync_if_configured(hub: &Hub) -> DResult<Option<PostizSyncOut>> {
    if hub.postiz_data.is_none() {
        return Ok(None);
    }
    sync_snapshot(hub, &Actor::system(), PostizSyncIn::default(), false).await.map(Some)
}

pub async fn sync(hub: &Hub, actor: &Actor, input: PostizSyncIn) -> DResult<PostizSyncOut> {
    actor.require(OPERATOR)?;
    sync_snapshot(hub, actor, input, true).await
}

async fn sync_snapshot(hub: &Hub, actor: &Actor, input: PostizSyncIn, manual: bool) -> DResult<PostizSyncOut> {
    let data = source(hub)?;
    let now = Utc::now();
    let start_date = input.start_date.unwrap_or(now - Duration::days(7));
    let end_date = input.end_date.unwrap_or(now + Duration::days(30));
    if end_date <= start_date || end_date - start_date > Duration::days(180) {
        return Err(invalid("invalid_postiz_window", "Postiz sync requires a positive date window of at most 180 days"));
    }

    for _ in 0..MAX_SYNC_ATTEMPTS {
        let base_gen = read_generation(&hub.db).await?;
        let integrations = data.list_integrations().await.map_err(remote_error)?;
        let posts = data.list_posts(start_date, end_date).await.map_err(remote_error)?;
        let synced_at = Utc::now();

        let mut tx = hub.db.begin().await?;
        // Serialize snapshot commits briefly (pure DB work, never across HTTP I/O).
        // If another commit landed while we were fetching, refetch so an older snapshot
        // can never overwrite a newer deletion or update.
        sqlx::query("lock table postiz_sync_state in exclusive mode").execute(&mut *tx).await?;
        if read_generation(&mut *tx).await? != base_gen {
            tx.rollback().await?;
            continue;
        }
        let mut changed = replace_integrations(&mut tx, &integrations, synced_at).await?;
        let ids: Vec<_> = posts.iter().map(|p| p.post_id.as_str()).collect();
        let dates: Vec<_> = posts.iter().map(|p| p.publish_date).collect();
        changed += sqlx::query(
            "insert into postiz_posts (post_id, integration_id, state, publish_date, release_url, content_preview, raw, synced_at)
             select distinct on (post_id, publish_date)
               post_id, integration_id, state, publish_date, release_url, content_preview, raw, $8
             from unnest($1::text[], $2::timestamptz[], $3::text[], $4::text[], $5::text[], $6::text[], $7::jsonb[])
               with ordinality as p(post_id, publish_date, integration_id, state, release_url, content_preview, raw, ord)
             order by post_id, publish_date, ord desc
             on conflict (post_id, publish_date) do update set integration_id = excluded.integration_id, state = excluded.state,
               release_url = excluded.release_url, content_preview = excluded.content_preview, raw = excluded.raw,
               synced_at = excluded.synced_at
             where (postiz_posts.integration_id, postiz_posts.state, postiz_posts.release_url, postiz_posts.content_preview, postiz_posts.raw)
               is distinct from (excluded.integration_id, excluded.state, excluded.release_url, excluded.content_preview, excluded.raw)",
        )
        .bind(&ids)
        .bind(&dates)
        .bind(posts.iter().map(|p| p.integration_id.as_str()).collect::<Vec<_>>())
        .bind(posts.iter().map(|p| p.state.as_str()).collect::<Vec<_>>())
        .bind(posts.iter().map(|p| p.release_url.as_deref()).collect::<Vec<_>>())
        .bind(posts.iter().map(|p| p.content_preview.as_str()).collect::<Vec<_>>())
        .bind(posts.iter().map(|p| &p.raw).collect::<Vec<_>>())
        .bind(synced_at)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        changed += sqlx::query(
            "delete from postiz_posts p where p.publish_date between $1 and $2
             and not exists (select 1 from unnest($3::text[], $4::timestamptz[]) as keep(post_id, publish_date)
                             where keep.post_id = p.post_id and keep.publish_date = p.publish_date)",
        )
        .bind(start_date)
        .bind(end_date)
        .bind(ids)
        .bind(dates)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        // Keep disjoint intervals so a narrow refresh does not claim freshness for
        // posts outside its window. Preserve only the uncovered parts of old intervals.
        sqlx::query(
            "with incoming as (select tstzrange($1, $2, '[]') as covered),
             old as (
                 delete from postiz_sync_windows p using incoming i where p.covered && i.covered
                 returning tstzmultirange(p.covered) - tstzmultirange(i.covered) as remaining, p.synced_at
             )
             insert into postiz_sync_windows (covered, synced_at)
             select piece, o.synced_at from old o cross join lateral unnest(o.remaining) piece
                where exists (select 1 from postiz_posts p where piece @> p.publish_date)
             union all select covered, $3 from incoming",
        )
        .bind(start_date)
        .bind(end_date)
        .bind(synced_at)
        .execute(&mut *tx)
        .await?;
        bump_generation(&mut tx, base_gen + 1, synced_at).await?;
        let output = PostizSyncOut {
            integrations_synced: integrations.len() as u64,
            posts_synced: posts.len() as u64,
            start_date,
            end_date,
            synced_at,
        };
        if manual || changed != 0 {
            audit(&mut tx, actor, "postiz.synced", "publisher", "postiz", json!(output)).await?;
        }
        tx.commit().await?;
        return Ok(output);
    }
    Err(conflict("postiz_sync_conflict", "concurrent Postiz sync updated the cache; retry"))
}

async fn replace_integrations(
    tx: &mut sqlx::PgConnection,
    integrations: &[RemotePostizIntegration],
    synced_at: DateTime<Utc>,
) -> DResult<u64> {
    let ids: Vec<_> = integrations.iter().map(|i| i.id.as_str()).collect();
    let changed = sqlx::query(
        "insert into postiz_integrations (id, name, identifier, profile, disabled, picture, raw, synced_at)
         select distinct on (id) id, name, identifier, profile, disabled, picture, raw, $8
         from unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::bool[], $6::text[], $7::jsonb[])
           with ordinality as i(id, name, identifier, profile, disabled, picture, raw, ord)
         order by id, ord desc
         on conflict (id) do update set name = excluded.name, identifier = excluded.identifier,
           profile = excluded.profile, disabled = excluded.disabled, picture = excluded.picture,
           raw = excluded.raw, synced_at = excluded.synced_at
         where (postiz_integrations.name, postiz_integrations.identifier, postiz_integrations.profile,
                postiz_integrations.disabled, postiz_integrations.picture, postiz_integrations.raw)
           is distinct from (excluded.name, excluded.identifier, excluded.profile, excluded.disabled, excluded.picture, excluded.raw)",
    )
    .bind(&ids)
    .bind(integrations.iter().map(|i| i.name.as_str()).collect::<Vec<_>>())
    .bind(integrations.iter().map(|i| i.identifier.as_str()).collect::<Vec<_>>())
    .bind(integrations.iter().map(|i| i.profile.as_deref()).collect::<Vec<_>>())
    .bind(integrations.iter().map(|i| i.disabled).collect::<Vec<_>>())
    .bind(integrations.iter().map(|i| i.picture.as_deref()).collect::<Vec<_>>())
    .bind(integrations.iter().map(|i| &i.raw).collect::<Vec<_>>())
    .bind(synced_at)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let deleted = sqlx::query("delete from postiz_integrations where not (id = any($1))").bind(ids).execute(&mut *tx).await?;
    Ok(changed + deleted.rows_affected())
}

pub async fn list_integrations(hub: &Hub, actor: &Actor, refresh: bool) -> DResult<Vec<PostizIntegration>> {
    actor.require(OPERATOR)?;
    const LIST: &str = "select to_jsonb(t) from (select id, name, identifier, profile, disabled, picture,
                         coalesce(s.integrations_synced_at, i.synced_at) as synced_at
                       from postiz_integrations i left join postiz_sync_state s on s.singleton order by name, id) t";
    let rows: Vec<Value> = sqlx::query_scalar(LIST).fetch_all(&hub.db).await?;
    if (rows.is_empty() || refresh)
        && let Some(data) = hub.postiz_data.as_deref()
    {
        for _ in 0..MAX_SYNC_ATTEMPTS {
            let base_gen = read_generation(&hub.db).await?;
            let integrations = data.list_integrations().await.map_err(remote_error)?;
            let mut tx = hub.db.begin().await?;
            sqlx::query("lock table postiz_sync_state in exclusive mode").execute(&mut *tx).await?;
            let existing: Vec<Value> = sqlx::query_scalar(LIST).fetch_all(&mut *tx).await?;
            if !refresh && !existing.is_empty() {
                tx.commit().await?;
                return decode(existing);
            }
            if read_generation(&mut *tx).await? != base_gen {
                tx.rollback().await?;
                continue;
            }
            let synced_at = Utc::now();
            replace_integrations(&mut tx, &integrations, synced_at).await?;
            bump_generation(&mut tx, base_gen + 1, synced_at).await?;
            let rows = sqlx::query_scalar(LIST).fetch_all(&mut *tx).await?;
            tx.commit().await?;
            return decode(rows);
        }
        return Err(conflict("postiz_sync_conflict", "concurrent Postiz sync updated the cache; retry"));
    }
    decode(rows)
}

pub async fn list_posts(hub: &Hub, actor: &Actor, query: PostizPostsQuery) -> DResult<Vec<PostizPost>> {
    actor.require(OPERATOR)?;
    if let (Some(start), Some(end)) = (query.start_date, query.end_date)
        && end < start
    {
        return Err(invalid("invalid_postiz_window", "end_date must not precede start_date"));
    }
    let rows = sqlx::query_scalar(
        "select to_jsonb(t) from (
           select p.post_id, p.integration_id, p.state, p.publish_date, p.release_url, p.content_preview,
             coalesce(w.synced_at, p.synced_at) as synced_at, matched.id as intent_id
           from postiz_posts p left join postiz_sync_windows w on w.covered @> p.publish_date
           left join lateral (
             select i.id from publication_intents i where i.provider_post_id = p.post_id order by i.updated_at desc, i.id limit 1
           ) matched on true
           where ($1::timestamptz is null or p.publish_date >= $1)
             and ($2::timestamptz is null or p.publish_date <= $2)
             and ($3::text is null or p.integration_id = $3)
           order by p.publish_date desc, p.post_id
         ) t",
    )
    .bind(query.start_date)
    .bind(query.end_date)
    .bind(query.integration_id)
    .fetch_all(&hub.db)
    .await?;
    decode(rows)
}

pub async fn find_slot(hub: &Hub, actor: &Actor, integration_id: &str) -> DResult<PostizSlotOut> {
    actor.require(OPERATOR)?;
    if integration_id.is_empty() || integration_id.trim() != integration_id {
        return Err(invalid("invalid_postiz_integration", "integration_id must be non-empty and trimmed"));
    }
    let postiz_suggested_at = source(hub)?.find_slot(integration_id).await.map_err(|error| match error {
        PortError::Rejected { status: 400, .. } => invalid("invalid_postiz_integration", "Postiz rejected the integration ID"),
        other => remote_error(other),
    })?;
    // Hub account IDs are the remote integration IDs for the Postiz transport.
    let rows = sqlx::query_scalar(
        "select to_jsonb(t) from (
          select 'hub_intent' as source, id::text as id, due_at as scheduled_at, state
          from publication_intents where account_id = $1 and due_at >= $2
            and state in ('scheduled', 'claimed', 'submitting', 'accepted')
          union all
          select 'postiz_post', post_id, publish_date, state from postiz_posts
          where integration_id = $1 and publish_date >= $2 and upper(state) not in ('ERROR', 'FAILED')
         ) t order by scheduled_at, source, id",
    )
    .bind(integration_id)
    .bind(postiz_suggested_at.checked_sub_signed(SLOT_COLLISION_WINDOW).unwrap_or(DateTime::<Utc>::MIN_UTC))
    .fetch_all(&hub.db)
    .await?;
    let (suggested_at, collisions) = avoid_collisions(postiz_suggested_at, &decode(rows)?)?;
    Ok(PostizSlotOut {
        integration_id: integration_id.into(),
        postiz_suggested_at,
        suggested_at,
        adjusted_for_collision: !collisions.is_empty(),
        collisions,
    })
}

fn avoid_collisions(mut candidate: DateTime<Utc>, occupied: &[PostizSlotCollision]) -> DResult<(DateTime<Utc>, Vec<PostizSlotCollision>)> {
    let mut seen = BTreeSet::new();
    let mut collisions = Vec::new();
    for _ in 0..200 {
        let mut latest = None;
        for item in occupied.iter().filter(|item| (item.scheduled_at - candidate).abs() < SLOT_COLLISION_WINDOW) {
            latest = latest.max(Some(item.scheduled_at));
            if seen.insert((&item.source, &item.id, item.scheduled_at)) {
                collisions.push(item.clone());
            }
        }
        let Some(latest) = latest else { return Ok((candidate, collisions)) };
        let Some(next) = latest.checked_add_signed(SLOT_COLLISION_WINDOW) else { break };
        candidate = next;
    }
    Err(DomainError::Unavailable { code: "postiz_slot_exhausted", message: "Could not find a conflict-free Postiz slot".into() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn agent_and_procedure_cannot_access_postiz() {
        let db = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://unused@localhost/unused").unwrap();
        db.close().await;
        let hub = crate::mail_calendar_tests::test_hub(db, Default::default());
        let mut actor = Actor::system();
        for role in [contracts::Role::Agent, contracts::Role::Procedure] {
            actor.principal.role = role;
            assert!(matches!(list_integrations(&hub, &actor, false).await, Err(DomainError::Forbidden(_))));
            assert!(matches!(list_integrations(&hub, &actor, true).await, Err(DomainError::Forbidden(_))));
            assert!(matches!(list_posts(&hub, &actor, PostizPostsQuery::default()).await, Err(DomainError::Forbidden(_))));
            assert!(matches!(find_slot(&hub, &actor, "channel").await, Err(DomainError::Forbidden(_))));
            assert!(matches!(sync(&hub, &actor, PostizSyncIn::default()).await, Err(DomainError::Forbidden(_))));
        }
    }

    #[test]
    fn slots_skip_hub_and_postiz_collisions_until_clear() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let hub = PostizSlotCollision { source: "hub_intent".into(), id: "1".into(), scheduled_at: at, state: "scheduled".into() };
        let post = PostizSlotCollision {
            source: "postiz_post".into(),
            id: "1".into(),
            scheduled_at: at + Duration::minutes(45),
            state: "QUEUE".into(),
        };
        assert_eq!(avoid_collisions(at, &[]).unwrap(), (at, vec![]));
        assert_eq!(avoid_collisions(at, std::slice::from_ref(&hub)).unwrap(), (at + Duration::minutes(30), vec![hub.clone()]));
        assert_eq!(
            avoid_collisions(post.scheduled_at, std::slice::from_ref(&post)).unwrap(),
            (at + Duration::minutes(75), vec![post.clone()])
        );
        assert_eq!(avoid_collisions(at, &[hub.clone(), hub.clone(), post.clone()]).unwrap(), (at + Duration::minutes(75), vec![hub, post]));
    }

    #[test]
    fn slots_report_each_occurrence_of_a_recurring_post() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let early = PostizSlotCollision { source: "postiz_post".into(), id: "series".into(), scheduled_at: at, state: "QUEUE".into() };
        let late = PostizSlotCollision { scheduled_at: at + Duration::minutes(45), ..early.clone() };
        assert_eq!(avoid_collisions(at, &[early.clone(), late.clone()]).unwrap(), (at + Duration::minutes(75), vec![early, late]));
    }
}
