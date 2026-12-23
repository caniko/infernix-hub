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
    if lock {
        sqlx::query("select 1 from inference_targets where provider_id=$1 and model_id=$2 and revision=$3 for update")
            .bind(&key.provider_id)
            .bind(&key.model_id)
            .bind(&key.revision)
            .execute(&mut **tx)
            .await?;
    }
    let mut policy: Policy = sqlx::query_as(
        "select g.source_grant,t.region,t.manifest,t.capabilities,g.max_vram_mib,g.spend_remaining,t.wake_cost,
           floor(extract(epoch from (g.valid_until-clock_timestamp()))*1000)::bigint valid_for_ms
         from inference_targets t join inference_grants g using(provider_id,model_id,revision,region)
         join model_source_grants s on s.id=g.source_grant
         where t.enabled and t.provider_id=$1 and t.model_id=$2 and t.revision=$3 and s.principal_name=$4
           and jsonb_typeof(s.provider_ids)='array' and s.provider_ids ? t.provider_id
           and g.valid_until>clock_timestamp() and g.allow_prompt and (not $5 or g.allow_image)
         order by g.spend_remaining desc,g.max_vram_mib desc limit 1 for share of s,g",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(&actor.principal.name)
    .bind(key.capability == InferenceCapability::Vision)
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
        "select principal_id=$4 and manifest_digest=$5 and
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
    let current: Option<(Uuid, bool, bool, String)> = sqlx::query_as(
        "select id,state='pending' and deadline>clock_timestamp(),
          case state when 'pending' then deadline+interval '5 minutes'>clock_timestamp()
                     when 'failed' then cooldown_until>clock_timestamp() else false end,manifest_digest
         from inference_wakes where provider_id=$1 and model_id=$2 and revision=$3 for update",
    )
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((id, pending, cooling, digest)) = current {
        if pending && digest == permit.manifest_digest {
            tx.commit().await?;
            return Ok(id);
        }
        if cooling {
            return Err(limited());
        }
    }
    let id = Uuid::new_v4();
    let capability = serde_json::to_value(key.capability).map_err(|_| denied())?;
    sqlx::query(
        "insert into inference_wakes(id,provider_id,model_id,revision,capability,manifest_digest,principal_id)
        values($1,$2,$3,$4,$5,$6,$7) on conflict(provider_id,model_id,revision) do update set
        id=excluded.id,capability=excluded.capability,state='pending',deadline=excluded.deadline,cooldown_until=null,
        manifest_digest=excluded.manifest_digest,principal_id=excluded.principal_id",
    )
    .bind(id)
    .bind(&key.provider_id)
    .bind(&key.model_id)
    .bind(&key.revision)
    .bind(capability.as_str().ok_or_else(denied)?)
    .bind(permit.manifest_digest)
    .bind(actor.principal.id)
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
        from inference_wakes w join inference_targets t using(provider_id,model_id,revision)
        where w.state='pending' and t.enabled and t.controller=$1 and exists
        (select 1 from model_source_grants s where s.principal_name=$1 and s.can_claim_operations and s.provider_ids ? t.provider_id)",
    )
    .bind(&actor.principal.name)
    .fetch_all(&hub.db)
    .await?)
}

pub async fn settle(hub: &Hub, actor: &Actor, id: Uuid, ready: bool) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let changed=sqlx::query("update inference_wakes w set state=case when $2 then 'ready' else 'failed' end,
        cooldown_until=case when not $2 then least(w.deadline,clock_timestamp())+interval '5 minutes' end
        from inference_targets t where w.id=$1 and w.state='pending' and (not $2 or w.deadline>clock_timestamp())
        and (w.provider_id,w.model_id,w.revision)=(t.provider_id,t.model_id,t.revision) and t.controller=$3 and t.enabled
        and exists(select 1 from model_source_grants s where s.principal_name=$3 and s.can_claim_operations and s.provider_ids ? t.provider_id)")
        .bind(id).bind(ready).bind(&actor.principal.name).execute(&hub.db).await?;
    if changed.rows_affected() != 1 {
        return Err(conflict("stale_wake", "wake not pending for this controller"));
    }
    Ok(())
}
