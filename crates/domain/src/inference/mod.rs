pub mod manifest;
use crate::{Actor, DResult, DomainError, Hub, conflict};
use contracts::{
    Role,
    providers::{InferenceCapabilities, InferenceCapability},
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Json};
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
    capability: String,
    manifest_digest: String,
    remaining_ms: i64,
}
#[derive(sqlx::FromRow)]
struct Policy {
    source_grant: Uuid,
    region: String,
    manifest: Json<manifest::Manifest>,
    capabilities: Json<InferenceCapabilities>,
    max_vram_mib: i64,
    spend_remaining: i64,
    wake_cost: i64,
    valid_for_ms: i64,
}
fn denied() -> DomainError {
    DomainError::Forbidden("no active inference grant".into())
}
fn limited() -> DomainError {
    DomainError::RateLimited { code: "inference_budget", message: "budget exhausted or wake cooling down".into() }
}

async fn authorize(tx: &mut Transaction<'_, Postgres>, actor: &Actor, key: &Target, lock: bool) -> DResult<(Permit, Policy)> {
    actor.require(&[Role::Member, Role::Agent])?;
    // Serialize competing principals on the target, not on a possibly absent wake row.
    let target_manifest: Option<Json<manifest::Manifest>> = sqlx::query_scalar(if lock {
        "select manifest from inference_targets where enabled and provider_id=$1 and model_id=$2 and revision=$3 for update"
    } else {
        "select manifest from inference_targets where enabled and provider_id=$1 and model_id=$2 and revision=$3"
    })
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(mut target_manifest) = target_manifest else {
        return Err(denied());
    };
    let target_digest = target_manifest.0.compile().ok();
    let query = if lock {
        "select g.source_grant,t.region,t.manifest,t.capabilities,g.max_vram_mib,g.spend_remaining,t.wake_cost,
           floor(extract(epoch from (g.valid_until-clock_timestamp()))*1000)::bigint valid_for_ms
         from inference_targets t join inference_grants g using(provider_id,model_id,revision,region)
         join model_source_grants s on s.id=g.source_grant
         where t.enabled and t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and s.principal_name=$4
           and jsonb_typeof(s.provider_ids)='array' and s.provider_ids ? t.provider_id
           and g.valid_until>clock_timestamp() and g.allow_prompt and (not $5 or g.allow_image)
         order by (g.max_vram_mib >= (t.manifest->>'vram_mib')::bigint) desc,
                  ($7::text is not null and exists (
                      select 1 from inference_wakes w
                      where w.provider_id=t.provider_id and w.model_id=t.model_id and w.revision=t.revision
                        and w.principal_id=$6 and w.source_grant=g.source_grant and w.manifest_digest=$7
                        and (w.state='ready' or (w.state='pending' and w.deadline>clock_timestamp()))
                  )) desc,
                  g.spend_remaining desc,g.max_vram_mib desc,g.source_grant limit 1 for share of s for update of g"
    } else {
        "select g.source_grant,t.region,t.manifest,t.capabilities,g.max_vram_mib,g.spend_remaining,t.wake_cost,
           floor(extract(epoch from (g.valid_until-clock_timestamp()))*1000)::bigint valid_for_ms
         from inference_targets t join inference_grants g using(provider_id,model_id,revision,region)
         join model_source_grants s on s.id=g.source_grant
         where t.enabled and t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and s.principal_name=$4
           and jsonb_typeof(s.provider_ids)='array' and s.provider_ids ? t.provider_id
           and g.valid_until>clock_timestamp() and g.allow_prompt and (not $5 or g.allow_image)
         order by (g.max_vram_mib >= (t.manifest->>'vram_mib')::bigint) desc,
                  ($7::text is not null and exists (
                      select 1 from inference_wakes w
                      where w.provider_id=t.provider_id and w.model_id=t.model_id and w.revision=t.revision
                        and w.principal_id=$6 and w.source_grant=g.source_grant and w.manifest_digest=$7
                        and (w.state='ready' or (w.state='pending' and w.deadline>clock_timestamp()))
                  )) desc,
                  g.spend_remaining desc,g.max_vram_mib desc,g.source_grant limit 1 for share of s,g"
    };
    let mut policy: Policy = sqlx::query_as(query)
        .bind(&key.provider_id)
        .bind(&key.model_id)
        .bind(&key.revision)
        .bind(&actor.principal.name)
        .bind(key.capability == InferenceCapability::Vision)
        .bind(actor.principal.id)
        .bind(target_digest.as_deref())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(denied)?;
    let caps = &policy.capabilities.0;
    let manifest = &mut policy.manifest.0;
    if !caps.supports(key.capability)
        || caps.revision != key.revision
        || caps.quantization != manifest.quantization
        || !manifest.allowed_regions.contains(&policy.region)
        || !manifest.files.iter().any(|f| f.rev == key.revision && Some(&f.sha256) != caps.pinned_projector_sha256.as_ref())
        || (key.capability == InferenceCapability::Vision
            && (manifest.files.len() < 2 || !manifest.files.iter().any(|p| Some(&p.sha256) == caps.pinned_projector_sha256.as_ref())))
    {
        return Err(denied());
    }
    if i64::from(manifest.vram_mib) > policy.max_vram_mib {
        return Err(limited());
    }
    let digest = manifest.compile()?;
    // A caller can use capacity they already paid for even when the wake
    // spent their last credit. Never carry that exemption across a repin.
    let (paid, cooling): (bool, bool) = sqlx::query_as(
        "select principal_id=$4 and manifest_digest=$5 and source_grant=$6 and
                  (state='ready' or (state='pending' and deadline>clock_timestamp())),
                case state when 'failed' then cooldown_until>clock_timestamp()
                    when 'pending' then deadline<=clock_timestamp() and deadline+interval '5 minutes'>clock_timestamp()
                    else false end
         from inference_wakes where provider_id=$1 and model_id=$2 and revision=$3",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(actor.principal.id)
    .bind(&digest)
    .bind(policy.source_grant)
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or_default();
    if cooling || (policy.wake_cost > policy.spend_remaining && !paid) {
        return Err(limited());
    }
    let permit = Permit {
        manifest_digest: digest,
        backend_image_digest: manifest.backend_image_digest.clone(),
        vram_mib: manifest.vram_mib,
        ctx_size: manifest.ctx_size,
        valid_for_ms: policy.valid_for_ms,
        region: policy.region.clone(),
        capabilities: policy.capabilities.0.clone(),
    };
    Ok((permit, policy))
}

pub async fn permit(hub: &Hub, actor: &Actor, key: &Target) -> DResult<Permit> {
    let mut tx = hub.db.begin().await?;
    let (permit, _) = authorize(&mut tx, actor, key, false).await?;
    tx.commit().await?;
    Ok(permit)
}

pub async fn wake(hub: &Hub, actor: &Actor, key: &Target) -> DResult<Uuid> {
    let mut tx = hub.db.begin().await?;
    let (permit, policy) = authorize(&mut tx, actor, key, true).await?;
    let current: Option<(Uuid, bool, bool, bool, String)> = sqlx::query_as(
        "select id,state='pending' and deadline>clock_timestamp()
            and exists(select 1 from authorized_inference_wakes a where a.id=w.id),
          state='ready',
          case state when 'pending' then deadline+interval '5 minutes'>clock_timestamp()
                     when 'failed' then cooldown_until>clock_timestamp() else false end,manifest_digest
         from inference_wakes w where provider_id=$1 and model_id=$2 and revision=$3 for update",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((id, pending, ready, cooling, digest)) = current {
        if (pending || ready) && digest == permit.manifest_digest {
            tx.commit().await?;
            return Ok(id);
        }
        if cooling {
            return Err(limited());
        }
    }
    let controller_ok = sqlx::query_scalar::<_, i32>(
        "select 1 from inference_targets t
         where t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and t.enabled
           and exists (select 1 from model_source_grants c
                       where c.principal_name=t.controller and c.can_claim_operations
                         and jsonb_typeof(c.provider_ids)='array' and c.provider_ids ? t.provider_id)",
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
    .bind(permit.manifest_digest)
    .bind(actor.principal.id)
    .bind(policy.source_grant)
    .execute(&mut *tx)
    .await?;
    let debit = sqlx::query(
        "update inference_grants set spend_remaining=spend_remaining-$1
         where source_grant=$2 and provider_id=$3 and model_id=$4 and revision=$5
         and spend_remaining >= $1 and valid_until>clock_timestamp()",
    )
    .bind(policy.wake_cost)
    .bind(policy.source_grant)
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

pub async fn pending(hub: &Hub, actor: &Actor) -> DResult<Vec<Pending>> {
    actor.require(&[Role::Collector])?;
    Ok(sqlx::query_as(
        "select w.id,w.provider_id,w.model_id,w.revision,w.capability,w.manifest_digest,
        floor(extract(epoch from (deadline-clock_timestamp()))*1000)::bigint remaining_ms
        from authorized_inference_wakes w where w.controller=$1 order by deadline,id",
    )
    .bind(&actor.principal.name)
    .fetch_all(&hub.db)
    .await?)
}

pub async fn settle(hub: &Hub, actor: &Actor, id: Uuid, ready: bool) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let changed = sqlx::query(
        "update inference_wakes w set state=case when $2 then 'ready' else 'failed' end,
        cooldown_until=case when not $2 then least(w.deadline,clock_timestamp())+interval '5 minutes' end
        from authorized_inference_wakes a where w.id=$1 and w.state='pending' and (not $2 or w.deadline>clock_timestamp())
        and w.id=a.id and a.controller=$3",
    )
    .bind(id)
    .bind(ready)
    .bind(&actor.principal.name)
    .execute(&hub.db)
    .await?;
    if changed.rows_affected() != 1 {
        return Err(conflict("stale_wake", "wake not pending for this controller"));
    }
    Ok(())
}

pub async fn mark_idle(hub: &Hub, actor: &Actor, key: &IdleTarget) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let authorized = sqlx::query_scalar::<_, i32>(
        "select 1 from inference_targets t
         where t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and t.controller=$4 and t.enabled
           and exists (select 1 from model_source_grants s
                       where s.principal_name=$4 and s.can_claim_operations
                         and jsonb_typeof(s.provider_ids)='array' and s.provider_ids ? t.provider_id)",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(&actor.principal.name)
    .fetch_optional(&hub.db)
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
    .execute(&hub.db)
    .await?;
    Ok(())
}
