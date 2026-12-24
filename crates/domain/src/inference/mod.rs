pub mod manifest;
use crate::{Actor, DResult, DomainError, Hub, conflict};
use contracts::{
    Role,
    providers::{InferenceCapabilities, InferenceCapability},
};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, Postgres, Row, Transaction, postgres::PgRow, types::Json};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Target {
    pub provider_id: String,
    pub model_id: String,
    pub revision: String,
    pub capability: InferenceCapability,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IdleTarget {
    pub wake_id: Uuid,
    pub provider_id: String,
    pub model_id: String,
    pub revision: String,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Permit {
    manifest_digest: String,
    backend_image_digest: String,
    vram_mib: u32,
    ctx_size: u32,
    valid_for_ms: i64,
    region: String,
    #[serde(flatten)]
    capabilities: InferenceCapabilities,
}
#[derive(Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Pending {
    id: Uuid,
    provider_id: String,
    model_id: String,
    revision: String,
    #[sqlx(json)]
    capability: InferenceCapability,
    manifest_digest: String,
    remaining_ms: i64,
}
#[derive(sqlx::FromRow)]
struct Runtime {
    region: String,
    manifest: Json<manifest::Manifest>,
    capabilities: Json<InferenceCapabilities>,
}

impl Runtime {
    fn supports(&self, revision: &str, capability: InferenceCapability) -> bool {
        let caps = &self.capabilities.0;
        caps.supports(capability)
            && caps.revision == revision
            && caps.quantization == self.manifest.quantization
            && self.manifest.allowed_regions.contains(&self.region)
            && self.manifest.has_model(revision, caps.pinned_projector_sha256.as_deref(), capability == InferenceCapability::Vision)
    }
}

#[derive(sqlx::FromRow)]
struct Grant {
    source_grant: Uuid,
    max_vram_mib: i64,
    spend_remaining: i64,
    wake_cost: i64,
    valid_for_ms: i64,
    paid: bool,
    cooling: bool,
}

#[derive(sqlx::FromRow)]
struct CurrentWake {
    id: Uuid,
    pending: Option<Json<InferenceCapability>>,
    ready: bool,
    cooling: bool,
    manifest_digest: String,
}

fn denied() -> DomainError {
    DomainError::Forbidden("no active inference grant".into())
}
fn limited() -> DomainError {
    DomainError::RateLimited { code: "inference_budget", message: "budget exhausted or wake cooling down".into() }
}

async fn authorize(tx: &mut Transaction<'_, Postgres>, actor: &Actor, key: &Target, lock: bool) -> DResult<(Runtime, Grant, String)> {
    actor.require(&[Role::Member, Role::Agent])?;
    // Serialize competing principals on the target, not on a possibly absent wake row.
    let mut runtime: Runtime = sqlx::query_as(if lock {
        "select region,manifest,capabilities from inference_targets where enabled and provider_id=$1 and model_id=$2 and revision=$3 for update"
    } else {
        "select region,manifest,capabilities from inference_targets where enabled and provider_id=$1 and model_id=$2 and revision=$3 for share"
    })
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(denied)?;
    if !runtime.supports(&key.revision, key.capability) {
        return Err(denied());
    }
    let digest = runtime.manifest.compile();
    // The target lock serializes debits. Prefer the grant that paid for this
    // exact runtime, even if it spent its last credit starting the model.
    let grant: Grant = sqlx::query_as(
        "select g.source_grant,g.max_vram_mib,g.spend_remaining,t.wake_cost,
           floor(extract(epoch from (g.valid_until-clock_timestamp()))*1000)::bigint valid_for_ms,
           (w.principal_id=$6 and w.source_grant=g.source_grant and w.manifest_digest=$7 and
             (w.state='ready' or (w.state='pending' and w.deadline>clock_timestamp()))) is true as paid,
           case w.state when 'failed' then w.cooldown_until>clock_timestamp()
                when 'pending' then w.deadline<=clock_timestamp() and w.deadline+interval '5 minutes'>clock_timestamp()
                else false end as cooling
         from inference_targets t join inference_grants g using(provider_id,model_id,revision,region)
         join model_source_grants s on s.id=g.source_grant
         left join inference_wakes w on (w.provider_id,w.model_id,w.revision)=(t.provider_id,t.model_id,t.revision)
         where t.enabled and t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and s.principal_name=$4
           and inference_grant_covers(s.provider_ids,t.provider_id)
           and g.valid_until>clock_timestamp() and g.allow_prompt and (not $5 or g.allow_image)
         order by (g.max_vram_mib >= $8) desc,paid desc,g.spend_remaining desc,g.max_vram_mib desc,g.source_grant
         limit 1 for share of s,g",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(&actor.principal.name)
    .bind(key.capability == InferenceCapability::Vision)
    .bind(actor.principal.id)
    .bind(digest.as_deref().ok())
    .bind(i64::from(runtime.manifest.vram_mib))
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(denied)?;
    if i64::from(runtime.manifest.vram_mib) > grant.max_vram_mib {
        return Err(limited());
    }
    if grant.cooling || (grant.wake_cost > grant.spend_remaining && !grant.paid) {
        return Err(limited());
    }
    Ok((runtime, grant, digest?))
}

pub async fn permit(hub: &Hub, actor: &Actor, key: &Target) -> DResult<Permit> {
    let mut tx = hub.db.begin().await?;
    let (runtime, grant, manifest_digest) = authorize(&mut tx, actor, key, false).await?;
    tx.commit().await?;
    Ok(Permit {
        manifest_digest,
        backend_image_digest: runtime.manifest.0.backend_image_digest,
        vram_mib: runtime.manifest.0.vram_mib,
        ctx_size: runtime.manifest.0.ctx_size,
        valid_for_ms: grant.valid_for_ms,
        region: runtime.region,
        capabilities: runtime.capabilities.0,
    })
}

pub async fn wake(hub: &Hub, actor: &Actor, key: &Target) -> DResult<Uuid> {
    let mut tx = hub.db.begin().await?;
    let (runtime, grant, digest) = authorize(&mut tx, actor, key, true).await?;
    let current: Option<CurrentWake> = sqlx::query_as(
        "select w.id,case when w.deadline>clock_timestamp() and a.max_vram_mib >= $4 then a.capability end as pending,
          w.state='ready' and w.principal_id is not null and w.source_grant is not null as ready,
          case w.state when 'pending' then w.deadline+interval '5 minutes'>clock_timestamp()
                       when 'failed' then w.cooldown_until>clock_timestamp() else false end as cooling,w.manifest_digest
         from inference_wakes w left join inference_wake_candidates a on a.id=w.id
         where w.provider_id=$1 and w.model_id=$2 and w.revision=$3 for update of w",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(i64::from(runtime.manifest.vram_mib))
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(wake) = current {
        if wake.manifest_digest == digest && (wake.ready || wake.pending.is_some_and(|cap| runtime.supports(&key.revision, cap.0))) {
            tx.commit().await?;
            return Ok(wake.id);
        }
        if wake.cooling {
            return Err(limited());
        }
    }
    let controller_ok = sqlx::query_scalar::<_, i32>(
        "select 1 from inference_controller_grants
         where provider_id=$1 and model_id=$2 and revision=$3 limit 1 for share",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .fetch_optional(&mut *tx)
    .await?
    .is_some();
    if !controller_ok {
        return Err(denied());
    }
    let id = Uuid::new_v4();
    let capability = serde_json::to_value(key.capability).map_err(|_| denied())?;
    sqlx::query(
        "insert into inference_wakes(id,provider_id,model_id,revision,capability,manifest_digest,principal_id,source_grant)
        values($1,$2,$3,$4,$5,$6,$7,$8) on conflict(provider_id,model_id,revision) do update set
        id=excluded.id,capability=excluded.capability,state='pending',deadline=excluded.deadline,cooldown_until=null,
        manifest_digest=excluded.manifest_digest,principal_id=excluded.principal_id,source_grant=excluded.source_grant",
    )
    .bind(id)
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(capability.as_str().ok_or_else(denied)?)
    .bind(digest)
    .bind(actor.principal.id)
    .bind(grant.source_grant)
    .execute(&mut *tx)
    .await?;
    let debit = sqlx::query(
        "update inference_grants set spend_remaining=spend_remaining-$1
         where source_grant=$2 and provider_id=$3 and model_id=$4 and revision=$5
         and spend_remaining >= $1 and valid_until>clock_timestamp()",
    )
    .bind(grant.wake_cost)
    .bind(grant.source_grant)
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .execute(&mut *tx)
    .await?;
    if debit.rows_affected() != 1 {
        return Err(limited());
    }
    tx.commit().await?;
    Ok(id)
}

fn validate_candidate(row: PgRow) -> Result<Option<Pending>, sqlx::Error> {
    let wake = Pending::from_row(&row)?;
    let mut runtime = match Runtime::from_row(&row) {
        Ok(runtime) => runtime,
        // A malformed registry entry must not hide unrelated valid starts.
        Err(sqlx::Error::ColumnDecode { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    let valid = runtime.supports(&wake.revision, wake.capability)
        && i64::from(runtime.manifest.vram_mib) <= row.try_get::<i64, _>("max_vram_mib")?
        && runtime.manifest.compile().is_ok_and(|digest| digest == wake.manifest_digest);
    Ok(valid.then_some(wake))
}

pub async fn pending(hub: &Hub, actor: &Actor) -> DResult<Vec<Pending>> {
    actor.require(&[Role::Collector])?;
    // Only dispatch starts with time left. Settlement still needs expired candidates for late failures.
    Ok(sqlx::query("select * from inference_wake_candidates where controller=$1 and remaining_ms>0 order by deadline,id")
        .bind(&actor.principal.name)
        .try_map(validate_candidate)
        .fetch_all(&hub.db)
        .await?
        .into_iter()
        .flatten()
        .collect())
}

pub async fn settle(hub: &Hub, actor: &Actor, id: Uuid, ready: bool) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let mut tx = hub.db.begin().await?;
    // Validate the same snapshot used for the transition. A stale candidate
    // rolls back before the new state becomes visible.
    let changed = sqlx::query(
        "update inference_wakes w set state=case when $2 then 'ready' else 'failed' end,
        cooldown_until=case when not $2 then least(w.deadline,clock_timestamp())+interval '5 minutes' end
        from inference_wake_candidates a where w.id=$1 and w.state='pending' and (not $2 or w.deadline>clock_timestamp())
        and w.id=a.id and a.controller=$3 returning a.*",
    )
    .bind(id)
    .bind(ready)
    .bind(&actor.principal.name)
    .try_map(validate_candidate)
    .fetch_optional(&mut *tx)
    .await?;
    if changed.flatten().is_none() {
        return Err(conflict("stale_wake", "wake not pending for this controller"));
    }
    tx.commit().await?;
    Ok(())
}

pub async fn mark_idle(hub: &Hub, actor: &Actor, key: &IdleTarget) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let mut tx = hub.db.begin().await?;
    let authorized = sqlx::query_scalar::<_, i32>(
        "select 1 from inference_controller_grants
         where provider_id=$1 and model_id=$2 and revision=$3 and controller=$4 limit 1 for share",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(&actor.principal.name)
    .fetch_optional(&mut *tx)
    .await?
    .is_some();
    if !authorized {
        return Err(DomainError::Forbidden("controller not authorized for target".into()));
    }
    sqlx::query(
        "update inference_wakes set state='idle'
         where id=$1 and provider_id=$2 and model_id=$3 and revision=$4 and state='ready'",
    )
    .bind(key.wake_id)
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}
