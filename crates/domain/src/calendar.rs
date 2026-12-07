use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Days, Months, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeDelta, TimeZone, Utc, Weekday};
use chrono_tz::Tz;
use contracts::{CalendarAgendaResponse, CalendarEvent, CalendarEventIn, CalendarSource, CalendarSourceUpsert, CalendarSyncResult};
use futures_util::TryStreamExt;
use sqlx::{PgConnection, types::Json};
use uuid::Uuid;

use crate::{Actor, DResult, DomainError, Hub, conflict, decode, decode_one, invalid};

/// Bump when an existing on-disk snapshot must be fetched and parsed again.
pub const CALENDAR_SYNC_SCHEMA_VERSION: i32 = 4;
const CALENDAR_MAX_EVENTS: usize = 5000;
const CALENDAR_PAYLOAD_BUDGET: usize = 32 * 1024 * 1024;

pub fn calendar_feed_digest(identity: &[&str]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut digest = Sha256::new();
    for part in identity {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    digest.finalize().into()
}

impl Hub {
    pub async fn upsert_calendar_source_system(&self, actor: &Actor, owner: &str, input: &CalendarSourceUpsert) -> DResult<CalendarSource> {
        let owner = Self::sync_owner(actor, owner)?;
        let mut tx = self.db.begin().await?;
        lock_calendar_config(&mut tx).await?;
        let source = upsert_calendar_source(&mut tx, owner, input).await?;
        tx.commit().await?;
        Ok(source)
    }

    pub async fn reconcile_calendar_sources<'a>(
        &self,
        actor: &Actor,
        sources: impl IntoIterator<Item = (&'a str, CalendarSourceUpsert)>,
        authoritative: bool,
    ) -> DResult<()> {
        Self::sync_owner(actor, "worker")?;
        let mut tx = self.db.begin().await?;
        lock_calendar_config(&mut tx).await?;
        let mut ids = Vec::new();
        for (owner, input) in sources {
            let source = upsert_calendar_source(&mut tx, Self::sync_owner(actor, owner)?, &input).await?;
            if authoritative {
                ids.push(source.id);
            }
        }
        if authoritative {
            sqlx::query(
                "update calendar_sources set enabled=false,status='disabled',sync_leased_until=null,updated_at=now()
                 where enabled and id <> all($1)",
            )
            .bind(ids)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_calendar_sources(&self, actor: &Actor) -> DResult<Vec<CalendarSource>> {
        let owner = self.resolve_owner(actor)?;
        decode(
            sqlx::query_scalar(
                "select case when owner=$1 then to_jsonb(s)-'sync_feed_digest'-'config_feed_digest'
                            else to_jsonb(s)-'sync_feed_digest'-'config_feed_digest'-'last_error'-'sync_etag' end
             from calendar_sources s where owner=$1 or (s.enabled and s.visibility='shared') order by label,id",
            )
            .bind(owner)
            .fetch_all(&self.db)
            .await?,
        )
    }

    pub async fn calendar_source_system(&self, actor: &Actor, owner: &str, label: &str) -> DResult<CalendarSource> {
        let owner = Self::sync_owner(actor, owner)?;
        let row = sqlx::query_scalar(
            "select to_jsonb(s)-'sync_feed_digest'-'config_feed_digest' from calendar_sources s where owner=$1 and label=$2",
        )
        .bind(owner)
        .bind(label)
        .fetch_optional(&self.db)
        .await?
        .ok_or(DomainError::NotFound("calendar source"))?;
        decode_one(row)
    }

    /// Returns the exact database expiry as the fence for the acquired lease.
    pub async fn acquire_calendar_sync_lease(&self, actor: &Actor, owner: &str, id: Uuid, seconds: u32) -> DResult<Option<DateTime<Utc>>> {
        let owner = Self::sync_owner(actor, owner)?;
        let expires = sqlx::query_scalar(
            "update calendar_sources set sync_leased_until=clock_timestamp()+make_interval(secs=>$3)
             where owner=$1 and id=$2 and enabled and (sync_leased_until is null or sync_leased_until<=clock_timestamp())
             returning sync_leased_until",
        )
        .bind(owner)
        .bind(id)
        .bind(f64::from(seconds.clamp(1, 3600)))
        .fetch_optional(&self.db)
        .await?;
        if expires.is_none() {
            let mut conn = self.db.acquire().await?;
            calendar_lease(&mut conn, owner, id).await?;
        }
        Ok(expires)
    }

    /// Scope a validator to the effective feed, including credentials resolved at sync time.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_calendar_feed(
        &self,
        actor: &Actor,
        owner: &str,
        id: Uuid,
        lease: DateTime<Utc>,
        expected_visibility: &str,
        config_digest: &[u8; 32],
        identity: &[&str],
    ) -> DResult<Option<String>> {
        let owner = Self::sync_owner(actor, owner)?;
        let digest = calendar_feed_digest(identity);
        let mut tx = self.db.begin().await?;
        let (_, active, expiry) = calendar_lease(&mut tx, owner, id).await?;
        if !active || expiry != Some(lease) {
            return Err(conflict("calendar_sync_lease", "calendar sync lease is no longer held"));
        }
        let (same, etag): (bool, Option<String>) = sqlx::query_as(
            "select sync_feed_digest is not distinct from $3,
                    case when sync_schema_version >= $4 then sync_etag end
             from calendar_sources where owner=$1 and id=$2 and config_feed_digest=$5 and visibility=$6",
        )
        .bind(owner)
        .bind(id)
        .bind(&digest[..])
        .bind(CALENDAR_SYNC_SCHEMA_VERSION)
        .bind(&config_digest[..])
        .bind(expected_visibility)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| conflict("calendar_feed_config", "calendar feed config is no longer current"))?;
        if !same {
            sqlx::query("delete from calendar_events where owner=$1 and source_id=$2").bind(owner).bind(id).execute(&mut *tx).await?;
            sqlx::query(
                "update calendar_sources set sync_feed_digest=$3,sync_etag=null,sync_schema_version=0,last_sync_at=null,
                     last_error=null,event_count=0,status='idle',updated_at=now() where owner=$1 and id=$2",
            )
            .bind(owner)
            .bind(id)
            .bind(&digest[..])
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(if same { etag } else { None })
    }

    /// Call only for a complete, successfully fetched snapshot. An empty
    /// complete snapshot clears events; a partial snapshot must never get here.
    pub async fn replace_calendar_source_events(
        &self,
        actor: &Actor,
        owner: &str,
        id: Uuid,
        lease: DateTime<Utc>,
        etag: Option<&str>,
        events: &[CalendarEventIn],
    ) -> DResult<CalendarSyncResult> {
        let owner = Self::sync_owner(actor, owner)?;
        let mut tx = self.db.begin().await?;
        let (visibility, active, expiry) = calendar_lease(&mut tx, owner, id).await?;
        if !active || expiry != Some(lease) {
            return Err(conflict("calendar_sync_lease", "calendar sync lease is no longer held"));
        }
        let mut keys = BTreeSet::new();
        for event in events {
            if event.uid.trim().is_empty() || event.ends_at < event.starts_at || !keys.insert((&event.uid, &event.recurrence_id)) {
                return Err(invalid("calendar_event", "invalid event UID, time range or duplicate occurrence"));
            }
        }
        let payload = Json(events);
        let mut bound_budget = 200_000;
        let ends_by: Vec<_> = events.iter().map(|event| recurrence_ends_by(event, &mut bound_budget)).collect();
        sqlx::query(
            "insert into calendar_events as e
                (owner,source_id,visibility,uid,recurrence_id,title,description,location,organizer,
                 attendees_json,starts_at,ends_at,timezone,dtstart_tz,dtstart_local,all_day,status,rrule,exdates,rdates,etag,recurrence_ends_by)
             select $1,$2,$3,uid,recurrence_id,title,description,location,organizer,attendees,
                 starts_at,ends_at,timezone,dtstart_tz,dtstart_local,all_day,status,rrule,
                 coalesce(exdates,'[]'::jsonb),coalesce(rdates,'[]'::jsonb),etag,($5::timestamptz[])[ordinality::int]
             from rows from (jsonb_to_recordset($4) as (uid text,recurrence_id text,title text,description text,location text,
                 organizer text,attendees jsonb,starts_at timestamptz,ends_at timestamptz,timezone text,
                 dtstart_tz text,dtstart_local text,all_day boolean,status text,rrule text,exdates jsonb,rdates jsonb,etag text)) with ordinality
             on conflict (source_id,uid,recurrence_id) do update set title=excluded.title,description=excluded.description,
                 location=excluded.location,organizer=excluded.organizer,attendees_json=excluded.attendees_json,
                 starts_at=excluded.starts_at,ends_at=excluded.ends_at,timezone=excluded.timezone,all_day=excluded.all_day,
                 dtstart_tz=excluded.dtstart_tz,dtstart_local=excluded.dtstart_local,status=excluded.status,rrule=excluded.rrule,
                 exdates=excluded.exdates,rdates=excluded.rdates,etag=excluded.etag,visibility=excluded.visibility,
                 recurrence_ends_by=excluded.recurrence_ends_by,updated_at=now()
             where e.owner=$1",
        )
        .bind(owner)
        .bind(id)
        .bind(visibility)
        .bind(payload)
        .bind(&ends_by)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "delete from calendar_events e where owner=$1 and source_id=$2 and not exists
                (select 1 from jsonb_to_recordset($3) as x(uid text,recurrence_id text)
                 where (x.uid,x.recurrence_id)=(e.uid,e.recurrence_id))",
        )
        .bind(owner)
        .bind(id)
        .bind(payload)
        .execute(&mut *tx)
        .await?;
        let (event_count, last_sync_at) = sqlx::query_as(
            "update calendar_sources set status='ok',sync_etag=$3,sync_leased_until=null,last_sync_at=now(),
                 last_error=null,event_count=$4,sync_schema_version=$5,updated_at=now()
             where owner=$1 and id=$2 returning event_count,last_sync_at",
        )
        .bind(owner)
        .bind(id)
        .bind(etag)
        .bind(events.len() as i64)
        .bind(CALENDAR_SYNC_SCHEMA_VERSION)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(CalendarSyncResult { event_count, last_sync_at })
    }

    /// Store a sanitized diagnostic; never mutate events, ETag or last successful sync.
    pub async fn record_calendar_sync_error(&self, actor: &Actor, owner: &str, id: Uuid, lease: DateTime<Utc>, error: &str) -> DResult<()> {
        self.finish_calendar_sync(actor, owner, id, lease, false, Some(error)).await
    }

    /// Release a non-replacing sync: no credentials, a fetch error, or HTTP 304.
    pub async fn finish_calendar_sync(
        &self,
        actor: &Actor,
        owner: &str,
        id: Uuid,
        lease: DateTime<Utc>,
        unchanged: bool,
        error: Option<&str>,
    ) -> DResult<()> {
        let owner = Self::sync_owner(actor, owner)?;
        let mut tx = self.db.begin().await?;
        let (_, active, expiry) = calendar_lease(&mut tx, owner, id).await?;
        if !active || expiry != Some(lease) {
            return Err(conflict("calendar_sync_lease", "calendar sync lease is no longer held"));
        }
        sqlx::query(
            "update calendar_sources set status=$3,last_error=$4,sync_leased_until=null,updated_at=now(),
             last_sync_at=case when $3='ok' then now() else last_sync_at end where owner=$1 and id=$2",
        )
        .bind(owner)
        .bind(id)
        .bind(if unchanged {
            "ok"
        } else if error.is_some() {
            "error"
        } else {
            "awaiting_credentials"
        })
        .bind(error.map(|e| crate::mail_bi::bounded_snippet(e, "")))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_calendar_events(&self, actor: &Actor, from: DateTime<Utc>, to: DateTime<Utc>) -> DResult<Vec<CalendarEvent>> {
        let owner = self.resolve_owner(actor)?;
        if from >= to || to - from > TimeDelta::days(366) {
            return Err(invalid("calendar_window", "provide a positive calendar window of at most 366 days"));
        }
        let mut stream = sqlx::query_scalar::<_, serde_json::Value>(
            "select to_jsonb(e) || jsonb_build_object('attendees',attendees_json,'visibility',s.visibility) from calendar_events e
             join calendar_sources s on (s.owner,s.id)=(e.owner,e.source_id) and s.enabled
             where (e.owner=$1 or s.visibility='shared') and (
                 (e.starts_at<$3 and (e.ends_at>$2 or (e.ends_at=e.starts_at and e.starts_at>=$2)))
                 or (e.recurrence_id='' and (e.recurrence_ends_by is null or e.recurrence_ends_by >= $2)
                     and (e.rdates<>'[]'::jsonb or (e.starts_at<$3 and e.rrule is not null)))
                 or (e.recurrence_id<>'' and exists (
                     select 1 from calendar_events base where base.source_id=e.source_id and base.owner=e.owner
                         and base.uid=e.uid and base.recurrence_id=''
                         and ((base.starts_at<$3 and (base.ends_at>$2 or (base.ends_at=base.starts_at and base.starts_at>=$2)))
                             or ((base.recurrence_ends_by is null or base.recurrence_ends_by >= $2)
                                 and (base.rdates<>'[]'::jsonb or (base.starts_at<$3 and base.rrule is not null))))
                 ))
             ) limit 5001",
        )
        .bind(owner)
        .bind(from)
        .bind(to)
        .fetch(&self.db);
        let mut rows = Vec::new();
        let mut raw_budget = CALENDAR_PAYLOAD_BUDGET;
        while let Some(raw) = stream.try_next().await? {
            if rows.len() >= CALENDAR_MAX_EVENTS {
                return Err(too_many_events());
            }
            let event: CalendarEvent = decode_one(raw)?;
            consume(&mut raw_budget, event_text_bytes(&event.event))?;
            rows.push(event);
        }
        expand_events(rows, from, to)
    }

    pub async fn calendar_agenda(&self, actor: &Actor, from: DateTime<Utc>, to: DateTime<Utc>) -> DResult<CalendarAgendaResponse> {
        Ok(CalendarAgendaResponse { from, to, events: self.list_calendar_events(actor, from, to).await? })
    }
}

// Serialize config writers. Snapshot writers instead take the source row lock.
async fn lock_calendar_config(conn: &mut PgConnection) -> DResult<()> {
    sqlx::query("select pg_advisory_xact_lock(hashtext('hub.calendar_sources.reconcile'))").execute(conn).await?;
    Ok(())
}

async fn upsert_calendar_source(conn: &mut PgConnection, owner: &str, input: &CalendarSourceUpsert) -> DResult<CalendarSource> {
    if input.label.trim().is_empty()
        || !matches!(input.provider.as_str(), "google_ics" | "caldav" | "google_api" | "ics_url")
        || !matches!(input.visibility.as_str(), "private" | "shared")
        || !input.color.strip_prefix('#').is_some_and(|hex| hex.len() == 6 && hex.bytes().all(|c| c.is_ascii_hexdigit()))
    {
        return Err(invalid("calendar_source", "invalid calendar label, provider, visibility or color"));
    }
    let config_digest = input.config_feed_digest.as_ref().map(|digest| &digest[..]);
    // Reset and lock the old snapshot before publishing a replacement or exposing it to other owners.
    let replaced: Option<Uuid> = sqlx::query_scalar(
        "update calendar_sources set sync_feed_digest=null,sync_etag=null,sync_schema_version=0,last_sync_at=null,
             last_error=null,event_count=0,status='idle',sync_leased_until=null
         where owner=$1 and label=$2 and (provider<>$3 or config_feed_digest is distinct from $5
             or ($4='shared' and (visibility='private' or (not enabled and $6))))
         returning id",
    )
    .bind(owner)
    .bind(&input.label)
    .bind(&input.provider)
    .bind(&input.visibility)
    .bind(config_digest)
    .bind(input.enabled)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(id) = replaced {
        sqlx::query("delete from calendar_events where owner=$1 and source_id=$2").bind(owner).bind(id).execute(&mut *conn).await?;
    }
    decode_one(
        sqlx::query_scalar(
            "insert into calendar_sources as s (owner,label,provider,visibility,color,enabled,status,config_feed_digest)
         values ($1,$2,$3,$4,$5,$6,case when $6 then 'idle' else 'disabled' end,$7)
         on conflict (owner,label) do update set provider=excluded.provider,visibility=excluded.visibility,color=excluded.color,
           enabled=excluded.enabled, status=case when not excluded.enabled then 'disabled' when not s.enabled then 'idle' else s.status end,
           config_feed_digest=excluded.config_feed_digest,
           sync_leased_until=case when excluded.enabled and not (s.visibility='shared' and excluded.visibility='private')
                                  then s.sync_leased_until end,
           updated_at=now() returning to_jsonb(s)-'sync_feed_digest'-'config_feed_digest'",
        )
        .bind(owner)
        .bind(&input.label)
        .bind(&input.provider)
        .bind(&input.visibility)
        .bind(&input.color)
        .bind(input.enabled)
        .bind(config_digest)
        .fetch_one(conn)
        .await?,
    )
}

async fn calendar_lease(conn: &mut PgConnection, owner: &str, id: Uuid) -> DResult<(String, bool, Option<DateTime<Utc>>)> {
    sqlx::query_as(
        "select visibility, enabled and coalesce(sync_leased_until>clock_timestamp(),false), sync_leased_until
         from calendar_sources where owner=$1 and id=$2 for update",
    )
    .bind(owner)
    .bind(id)
    .fetch_optional(conn)
    .await?
    .ok_or(DomainError::NotFound("calendar source"))
}

fn too_many_events() -> DomainError {
    invalid("calendar_window", "calendar window has too many events; request a narrower range")
}

fn overlaps(start: DateTime<Utc>, end: DateTime<Utc>, from: DateTime<Utc>, to: DateTime<Utc>) -> bool {
    start < to && (end > from || (end == start && start >= from))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OccurrenceKey {
    Date(NaiveDate),
    Instant(DateTime<Utc>),
}

impl OccurrenceKey {
    fn parse(value: &str) -> Option<Self> {
        NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .or_else(|_| NaiveDate::parse_from_str(value, "%Y%m%d"))
            .map(Self::Date)
            .ok()
            .or_else(|| value.parse().ok().map(Self::Instant))
            .or_else(|| NaiveDateTime::parse_from_str(value, "%Y%m%dT%H%M%SZ").ok().map(|local| Self::Instant(local.and_utc())))
    }

    fn start(self, zone: Tz, time: NaiveTime) -> Option<DateTime<Utc>> {
        match self {
            Self::Date(date) => local_start(zone, date.and_time(time)),
            Self::Instant(start) => Some(start),
        }
    }
}

fn local_start(zone: Tz, local: NaiveDateTime) -> Option<DateTime<Utc>> {
    // RFC 5545: repeated wall times use their first occurrence; nonexistent
    // times generated by a recurrence rule are skipped and do not count.
    zone.from_local_datetime(&local).earliest().map(|time| time.to_utc())
}

fn checked_local(time: DateTime<Utc>, zone: Tz) -> Option<NaiveDateTime> {
    let utc = time.naive_utc();
    utc.checked_add_offset(zone.offset_from_utc_datetime(&utc).fix())
}

fn event_zone(event: &CalendarEventIn) -> Tz {
    if event.all_day { chrono_tz::UTC } else { event.dtstart_tz.as_deref().unwrap_or(&event.timezone).parse().unwrap_or(chrono_tz::UTC) }
}

fn event_local_start(event: &CalendarEventIn, zone: Tz) -> Option<NaiveDateTime> {
    event.dtstart_local.or_else(|| checked_local(event.starts_at, zone))
}

fn recurrence_ends_by(event: &CalendarEventIn, budget: &mut usize) -> Option<DateTime<Utc>> {
    if event.rrule.is_none() && event.rdates.is_empty() {
        return None;
    }
    let zone = event_zone(event);
    let local = event_local_start(event, zone)?;
    let time = local.time();
    let duration = event.ends_at - event.starts_at;
    let rule_end = match event.rrule.as_deref() {
        Some(rule) => {
            let parsed = Rule::parse(rule)?;
            if let Some(until) = parsed.until_in(zone, time) {
                until.checked_add_signed(duration)?
            } else if parsed.count.is_some() {
                let mut starts = vec![event.starts_at];
                parsed
                    .starts(event.starts_at, local, zone, duration, event.starts_at, DateTime::<Utc>::MAX_UTC, budget, &mut starts)
                    .ok()?;
                starts.into_iter().max()?.checked_add_signed(duration)?
            } else {
                return None;
            }
        }
        None => event.ends_at,
    };
    Some(
        event
            .rdates
            .iter()
            .filter_map(|value| {
                let (start, end) = parse_rdate(value, zone, time)?;
                end.or_else(|| start.checked_add_signed(duration))
            })
            .fold(rule_end.max(event.ends_at), DateTime::max),
    )
}

fn parse_rdate(value: &str, zone: Tz, time: NaiveTime) -> Option<(DateTime<Utc>, Option<DateTime<Utc>>)> {
    let (key, end) = value.split_once('/').map_or((value, None), |(key, end)| (key, Some(end)));
    let start = OccurrenceKey::parse(key)?.start(zone, time)?;
    let end = match end {
        Some(end) => Some(end.parse::<DateTime<Utc>>().ok().filter(|end| *end > start)?),
        None => None,
    };
    Some((start, end))
}

fn expand_events(rows: Vec<CalendarEvent>, from: DateTime<Utc>, to: DateTime<Utc>) -> DResult<Vec<CalendarEvent>> {
    let mut exceptions = BTreeMap::<Uuid, BTreeMap<String, BTreeSet<OccurrenceKey>>>::new();
    for row in &rows {
        if let Some(key) = OccurrenceKey::parse(&row.event.recurrence_id) {
            exceptions.entry(row.source_id).or_default().entry(row.event.uid.clone()).or_default().insert(key);
        }
    }
    let mut budget = 2_000_000;
    let mut payload_budget = CALENDAR_PAYLOAD_BUDGET;
    let mut result = Vec::new();
    for mut row in rows {
        let event = &mut row.event;
        if event.status.eq_ignore_ascii_case("cancelled") {
            continue;
        }
        if !event.recurrence_id.is_empty() {
            if overlaps(event.starts_at, event.ends_at, from, to) {
                consume(&mut payload_budget, event_text_bytes(event))?;
                result.push(row);
            }
        } else {
            let zone = event_zone(event);
            let Some(local) = event_local_start(event, zone) else { continue };
            let duration = event.ends_at - event.starts_at;
            let rule = event.rrule.as_deref().and_then(Rule::parse);
            if rule.is_none() && event.rrule.is_some() {
                tracing::warn!(source_id = %row.source_id, "unsupported or invalid calendar RRULE; only explicit dates will be shown");
            }
            let recurring = rule.is_some() || !event.rdates.is_empty();
            let mut starts = Vec::new();
            if let Some(rule) = rule {
                rule.starts(event.starts_at, local, zone, duration, from, to, &mut budget, &mut starts)?;
            }
            // DTSTART belongs to the recurrence set even when it fails a BY filter.
            if overlaps(event.starts_at, event.ends_at, from, to) {
                starts.push(event.starts_at);
            }
            let rdates = std::mem::take(&mut event.rdates);
            let exdates = std::mem::take(&mut event.exdates);
            consume(&mut budget, rdates.len() + exdates.len())?;
            let mut period_durations = BTreeMap::new();
            for value in &rdates {
                let Some((start, end)) = parse_rdate(value, zone, local.time()) else { continue };
                if let Some(end) = end {
                    period_durations.insert(start, end - start);
                }
                if end.or_else(|| start.checked_add_signed(duration)).is_some_and(|end| overlaps(start, end, from, to)) {
                    starts.push(start);
                }
            }
            starts.sort_unstable();
            starts.dedup();
            let excluded: BTreeSet<_> = exdates.iter().filter_map(|value| OccurrenceKey::parse(value)).collect();
            let overridden = exceptions.get_mut(&row.source_id).and_then(|series| series.remove(event.uid.as_str()));
            let all_day = event.all_day;
            let payload_bytes = event_text_bytes(event);
            for start in starts {
                let keys = [Some(OccurrenceKey::Instant(start)), checked_local(start, zone).map(|local| OccurrenceKey::Date(local.date()))];
                if keys
                    .into_iter()
                    .flatten()
                    .any(|key| excluded.contains(&key) || overridden.as_ref().is_some_and(|keys| keys.contains(&key)))
                {
                    continue;
                }
                let duration = period_durations.get(&start).copied().unwrap_or(duration);
                let Some(end) = start.checked_add_signed(duration).filter(|end| overlaps(start, *end, from, to)) else { continue };
                consume(&mut payload_budget, payload_bytes)?;
                let mut occurrence = row.clone();
                occurrence.event.starts_at = start;
                occurrence.event.ends_at = end;
                if recurring {
                    occurrence.event.recurrence_id = if all_day { start.date_naive().to_string() } else { start.to_rfc3339() };
                }
                result.push(occurrence);
                if result.len() > CALENDAR_MAX_EVENTS {
                    return Err(too_many_events());
                }
            }
        }
        if result.len() > CALENDAR_MAX_EVENTS {
            return Err(too_many_events());
        }
    }
    result.sort_by(|a, b| {
        (a.event.starts_at, a.source_id, a.id, &a.event.recurrence_id).cmp(&(b.event.starts_at, b.source_id, b.id, &b.event.recurrence_id))
    });
    Ok(result)
}

fn event_text_bytes(event: &CalendarEventIn) -> usize {
    event.uid.len()
        + event.recurrence_id.len()
        + event.title.len()
        + event.description.len()
        + event.location.len()
        + event.organizer.len()
        + event.timezone.len()
        + event.status.len()
        + event.dtstart_tz.as_ref().map_or(0, String::len)
        + event.dtstart_local.map_or(0, |_| 19)
        + event.rrule.as_ref().map_or(0, String::len)
        + event.etag.as_ref().map_or(0, String::len)
        + event.attendees.iter().chain(&event.rdates).chain(&event.exdates).map(String::len).sum::<usize>()
}

fn consume(budget: &mut usize, amount: usize) -> DResult<()> {
    *budget = budget.checked_sub(amount).ok_or_else(too_many_events)?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Frequency {
    Daily,
    Weekly,
    Monthly,
    Yearly,
}

struct Rule<'a> {
    freq: Frequency,
    interval: u32,
    count: Option<u32>,
    until: Option<&'a str>,
    weekdays: Vec<(Weekday, i32)>,
    month_days: Vec<i32>,
    months: Vec<u32>,
    positions: Vec<i32>,
    week_start: Weekday,
}

fn weekday(value: &str) -> Option<Weekday> {
    Some(match value {
        "MO" => Weekday::Mon,
        "TU" => Weekday::Tue,
        "WE" => Weekday::Wed,
        "TH" => Weekday::Thu,
        "FR" => Weekday::Fri,
        "SA" => Weekday::Sat,
        "SU" => Weekday::Sun,
        _ => return None,
    })
}

fn week_offset(date: NaiveDate, week_start: Weekday) -> u64 {
    u64::from((date.weekday().num_days_from_monday() + 7 - week_start.num_days_from_monday()) % 7)
}

fn month_start(date: NaiveDate) -> NaiveDate {
    date.with_day(1).expect("day 1 exists")
}

fn month_length(date: NaiveDate) -> i32 {
    match date.month() {
        2 if date.leap_year() => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

impl<'a> Rule<'a> {
    fn parse(raw: &'a str) -> Option<Self> {
        if raw.len() > 1024 {
            return None;
        }
        let mut fields = BTreeSet::new();
        let (mut freq, mut count, mut until) = (None, None, None);
        let mut interval = 1;
        let mut weekdays = Vec::new();
        let mut month_days = Vec::new();
        let mut months = Vec::new();
        let mut positions = Vec::new();
        let mut week_start = Weekday::Mon;
        for field in raw.strip_prefix("RRULE:").unwrap_or(raw).split(';') {
            let (name, value) = field.split_once('=')?;
            if !fields.insert(name) {
                return None;
            }
            match name {
                "FREQ" => {
                    freq = Some(match value {
                        "DAILY" => Frequency::Daily,
                        "WEEKLY" => Frequency::Weekly,
                        "MONTHLY" => Frequency::Monthly,
                        "YEARLY" => Frequency::Yearly,
                        _ => return None,
                    });
                }
                "INTERVAL" => interval = value.parse::<u32>().ok().filter(|&n| n > 0)?,
                "COUNT" => count = Some(value.parse::<u32>().ok().filter(|&n| n > 0)?),
                "UNTIL" => {
                    if OccurrenceKey::parse(value).is_none() {
                        NaiveDateTime::parse_from_str(value, "%Y%m%dT%H%M%S").ok()?;
                    }
                    until = Some(value);
                }
                "BYDAY" => {
                    for part in value.split(',') {
                        let (ordinal, day) = part.split_at_checked(part.len().checked_sub(2)?)?;
                        let day = weekday(day)?;
                        let ordinal = if ordinal.is_empty() {
                            0
                        } else {
                            ordinal.parse::<i32>().ok().filter(|n| (-53..=53).contains(n) && *n != 0)?
                        };
                        weekdays.push((day, ordinal));
                    }
                }
                "BYMONTHDAY" => {
                    for part in value.split(',') {
                        month_days.push(part.parse::<i32>().ok().filter(|n| (-31..=31).contains(n) && *n != 0)?);
                    }
                }
                "BYMONTH" => {
                    for part in value.split(',') {
                        months.push(part.parse::<u32>().ok().filter(|n| (1..=12).contains(n))?);
                    }
                }
                "BYSETPOS" => {
                    for part in value.split(',') {
                        positions.push(part.parse::<i32>().ok().filter(|n| (-366..=366).contains(n) && *n != 0)?);
                    }
                }
                "WKST" => week_start = weekday(value)?,
                _ => return None,
            }
        }
        let freq = freq?;
        if (count.is_some() && until.is_some())
            || (freq == Frequency::Weekly && !month_days.is_empty())
            || (matches!(freq, Frequency::Daily | Frequency::Weekly) && weekdays.iter().any(|&(_, ordinal)| ordinal != 0))
            || (!positions.is_empty() && weekdays.is_empty() && month_days.is_empty() && months.is_empty())
        {
            return None;
        }
        Some(Self { freq, interval, count, until, weekdays, month_days, months, positions, week_start })
    }

    fn matches(&self, date: NaiveDate, anchor: NaiveDate) -> bool {
        if !self.months.is_empty() && !self.months.contains(&date.month()) {
            return false;
        }
        let day = date.day() as i32;
        if !self.month_days.is_empty() && !self.month_days.contains(&day) && !self.month_days.contains(&(day - month_length(date) - 1)) {
            return false;
        }
        if !self.weekdays.is_empty() {
            let (position, length) = if self.freq == Frequency::Yearly && self.months.is_empty() {
                (date.ordinal() as i32, if date.leap_year() { 366 } else { 365 })
            } else {
                (day, month_length(date))
            };
            return self.weekdays.iter().any(|&(weekday, ordinal)| {
                weekday == date.weekday()
                    && (ordinal == 0 || ordinal == (position - 1) / 7 + 1 || ordinal == -((length - position) / 7 + 1))
            });
        }
        match self.freq {
            Frequency::Daily => true,
            Frequency::Weekly => date.weekday() == anchor.weekday(),
            Frequency::Monthly => !self.month_days.is_empty() || date.day() == anchor.day(),
            Frequency::Yearly => {
                !self.month_days.is_empty() || (date.day() == anchor.day() && (!self.months.is_empty() || date.month() == anchor.month()))
            }
        }
    }

    fn until_in(&self, zone: Tz, time: NaiveTime) -> Option<DateTime<Utc>> {
        let value = self.until?;
        OccurrenceKey::parse(value)
            .and_then(|key| key.start(zone, time))
            .or_else(|| local_start(zone, NaiveDateTime::parse_from_str(value, "%Y%m%dT%H%M%S").ok()?))
    }

    #[allow(clippy::too_many_arguments)]
    fn starts(
        &self,
        anchor: DateTime<Utc>,
        local: NaiveDateTime,
        zone: Tz,
        duration: TimeDelta,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        budget: &mut usize,
        starts: &mut Vec<DateTime<Utc>>,
    ) -> DResult<()> {
        let date = local.date();
        let until = self.until_in(zone, local.time());
        let first = match self.freq {
            Frequency::Daily => date,
            Frequency::Weekly => date.checked_sub_days(Days::new(week_offset(date, self.week_start))).unwrap_or(date),
            Frequency::Monthly => month_start(date),
            Frequency::Yearly => date.with_ordinal(1).expect("day 1 exists"),
        };
        let earliest = from.checked_sub_signed(duration).unwrap_or(DateTime::<Utc>::MIN_UTC);
        // UTC padding covers local dates displaced by a timezone offset without
        // converting Chrono's UTC extrema to out-of-range local timestamps.
        let lower = earliest.date_naive().pred_opt().unwrap_or(NaiveDate::MIN);
        let upper = until.map_or(to, |until| until.min(to)).date_naive().succ_opt().unwrap_or(NaiveDate::MAX);
        let interval = u64::from(self.interval);
        let days = (lower - first).num_days().max(0) as u64;
        let months = ((lower.year() - first.year()) * 12 + lower.month() as i32 - first.month() as i32).max(0) as u64;
        let mut index = if self.count.is_some() {
            0
        } else {
            match self.freq {
                Frequency::Daily => days / interval,
                Frequency::Weekly => days / (7 * interval),
                Frequency::Monthly => months / interval,
                Frequency::Yearly => months / (12 * interval),
            }
        };
        let mut seen = 1; // DTSTART counts even when excluded or outside the window.
        let mut candidates = Vec::new();
        while self.count.is_none_or(|count| seen < count) {
            consume(budget, 1)?;
            let step = index * interval;
            index += 1;
            let add_months = |n| first.checked_add_months(Months::new(u32::try_from(n).ok()?));
            let (period, span) = match self.freq {
                Frequency::Daily => (first.checked_add_days(Days::new(step)), 1),
                Frequency::Weekly => (first.checked_add_days(Days::new(step * 7)), 7),
                Frequency::Monthly => (add_months(step), 0),
                Frequency::Yearly => (add_months(step * 12), 0),
            };
            let Some(period) = period.filter(|p| *p <= upper) else { break };
            let span = match self.freq {
                Frequency::Monthly => month_length(period) as u64,
                Frequency::Yearly => {
                    if period.leap_year() {
                        366
                    } else {
                        365
                    }
                }
                _ => span,
            };
            consume(budget, span as usize * (1 + self.weekdays.len() + self.month_days.len() + self.months.len()))?;
            let mut period_starts = (0..span).filter_map(|day| {
                let candidate = period.checked_add_days(Days::new(day))?;
                self.matches(candidate, date).then(|| local_start(zone, candidate.and_time(local.time())))?
            });
            candidates.clear();
            if !self.positions.is_empty() {
                candidates.extend(period_starts.by_ref());
                consume(budget, candidates.len() * self.positions.len())?;
            }
            let len = candidates.len() as i32;
            let selected = candidates.iter().copied().enumerate().filter_map(|(i, start)| {
                let i = i as i32;
                (self.positions.contains(&(i + 1)) || self.positions.contains(&(i - len))).then_some(start)
            });
            for start in period_starts.chain(selected) {
                if start <= anchor {
                    continue;
                }
                if start >= to || until.is_some_and(|until| start > until) {
                    return Ok(());
                }
                if start.checked_add_signed(duration).is_some_and(|end| overlaps(start, end, from, to)) {
                    starts.push(start);
                    if starts.len() > 10_000 {
                        return Err(too_many_events());
                    }
                }
                seen += 1;
                if self.count == Some(seen) {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(iso: &str) -> DateTime<Utc> {
        iso.parse().unwrap()
    }

    fn occurrences(start: &str, rule: &str, from: &str, to: &str) -> Vec<DateTime<Utc>> {
        let start = time(start);
        let mut starts = Vec::new();
        let duration = TimeDelta::hours(1);
        let (from, to) = (time(from), time(to));
        if overlaps(start, start + duration, from, to) {
            starts.push(start);
        }
        Rule::parse(rule)
            .unwrap()
            .starts(start, start.naive_utc(), chrono_tz::UTC, duration, from, to, &mut 2_000_000, &mut starts)
            .unwrap();
        starts
    }

    #[test]
    fn bysetpos_selects_from_each_complete_period_before_counting() {
        let start = "2026-01-20T09:00:00Z";
        let from = "2026-01-01T00:00:00Z";
        let to = "2026-04-01T00:00:00Z";
        assert_eq!(
            occurrences(start, "FREQ=MONTHLY;COUNT=3;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1", from, to),
            [start, "2026-01-30T09:00:00Z", "2026-02-27T09:00:00Z"].map(time)
        );
        assert_eq!(
            occurrences(start, "FREQ=MONTHLY;COUNT=3;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=2", from, to),
            [start, "2026-02-03T09:00:00Z", "2026-03-03T09:00:00Z"].map(time)
        );
    }

    #[test]
    fn recurrence_respects_frequency_interval_window_and_count() {
        let start = "2026-01-01T10:00:00Z";
        let from = "2026-01-03T10:30:00Z"; // Overlaps the first occurrence in the window.
        let to = "2026-02-01T10:00:00Z";
        assert_eq!(
            occurrences(start, "FREQ=DAILY;INTERVAL=2;COUNT=3", from, to),
            [time("2026-01-03T10:00:00Z"), time("2026-01-05T10:00:00Z")]
        );
        assert_eq!(
            occurrences(start, "RRULE:FREQ=WEEKLY;UNTIL=20260115T100000Z", from, to),
            [time("2026-01-08T10:00:00Z"), time("2026-01-15T10:00:00Z")]
        );
    }

    #[test]
    fn recurrence_skips_invalid_month_days_and_leap_years_without_drift() {
        assert_eq!(
            occurrences("2026-01-31T10:00:00Z", "FREQ=MONTHLY;COUNT=3", "2026-02-01T00:00:00Z", "2026-06-01T00:00:00Z"),
            [time("2026-03-31T10:00:00Z"), time("2026-05-31T10:00:00Z")]
        );
        assert_eq!(
            occurrences("2024-02-29T10:00:00Z", "FREQ=YEARLY;COUNT=2", "2025-01-01T00:00:00Z", "2029-01-01T00:00:00Z"),
            [time("2028-02-29T10:00:00Z")]
        );
    }

    #[test]
    fn recurrence_jumps_to_recent_window_and_ignores_unsupported_rules() {
        assert_eq!(
            occurrences("1900-01-01T10:00:00Z", "FREQ=DAILY", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"),
            [time("2026-01-01T10:00:00Z")]
        );
        assert!(Rule::parse("FREQ=DAILY;INTERVAL=0").is_none());
        assert!(Rule::parse("FREQ=WEEKLY;BYDAY=-1FR").is_none());
    }

    #[test]
    fn byday_monthday_month_and_week_start() {
        let from = "2026-01-01T00:00:00Z";
        assert_eq!(
            occurrences("2026-01-04T10:00:00Z", "FREQ=WEEKLY;INTERVAL=2;BYDAY=MO,SU;WKST=SU;COUNT=4", from, "2026-02-01T00:00:00Z"),
            [time("2026-01-04T10:00:00Z"), time("2026-01-05T10:00:00Z"), time("2026-01-18T10:00:00Z"), time("2026-01-19T10:00:00Z")]
        );
        assert_eq!(
            occurrences("2026-01-12T10:00:00Z", "FREQ=MONTHLY;BYDAY=2MO,-1FR;COUNT=4", from, "2026-03-01T00:00:00Z"),
            [time("2026-01-12T10:00:00Z"), time("2026-01-30T10:00:00Z"), time("2026-02-09T10:00:00Z"), time("2026-02-27T10:00:00Z")]
        );
        assert_eq!(
            occurrences("2026-01-01T10:00:00Z", "FREQ=YEARLY;BYMONTH=1,2;BYMONTHDAY=1,-1;UNTIL=20260228", from, "2026-03-01T00:00:00Z"),
            [time("2026-01-01T10:00:00Z"), time("2026-01-31T10:00:00Z"), time("2026-02-01T10:00:00Z"), time("2026-02-28T10:00:00Z")]
        );
    }

    #[test]
    fn recurrence_keeps_local_time_across_both_dst_transitions() {
        let starts = |anchor, to| {
            let mut found = Vec::new();
            Rule::parse("FREQ=DAILY;COUNT=3")
                .unwrap()
                .starts(
                    time(anchor),
                    checked_local(time(anchor), chrono_tz::Europe::Berlin).unwrap(),
                    chrono_tz::Europe::Berlin,
                    TimeDelta::hours(1),
                    time(anchor),
                    time(to),
                    &mut 2_000_000,
                    &mut found,
                )
                .unwrap();
            found
        };
        assert_eq!(starts("2026-03-28T08:00:00Z", "2026-04-04T00:00:00Z"), [time("2026-03-29T07:00:00Z"), time("2026-03-30T07:00:00Z")]);
        assert_eq!(starts("2026-03-28T01:30:00Z", "2026-04-04T00:00:00Z"), [time("2026-03-30T00:30:00Z"), time("2026-03-31T00:30:00Z")]);
        assert_eq!(starts("2026-10-24T00:30:00Z", "2026-10-29T00:00:00Z"), [time("2026-10-25T00:30:00Z"), time("2026-10-26T01:30:00Z")]);
    }

    #[test]
    fn recurrence_keeps_declared_anchor_in_dst_gap() {
        let row: CalendarEvent = serde_json::from_value(serde_json::json!({
            "id": Uuid::nil(), "source_id": Uuid::nil(), "owner": "alice", "visibility": "private",
            "uid": "gap", "starts_at": "2026-03-08T07:30:00Z", "ends_at": "2026-03-08T08:30:00Z",
            "dtstart_tz": "America/New_York", "dtstart_local": "2026-03-08T02:30:00",
            "updated_at": "2026-03-08T00:00:00Z", "rrule": "FREQ=DAILY;COUNT=2"
        }))
        .unwrap();
        let events = expand_events(vec![row], time("2026-03-09T00:00:00Z"), time("2026-03-10T00:00:00Z")).unwrap();
        assert_eq!(events.iter().map(|row| row.event.starts_at).collect::<Vec<_>>(), [time("2026-03-09T06:30:00Z")]);
    }

    #[test]
    fn recurrence_ends_by_bounds_count_rules_with_rdates() {
        let mut budget = 200_000;
        let event: CalendarEventIn = serde_json::from_value(serde_json::json!({
            "uid": "counted",
            "starts_at": "2026-01-01T09:00:00Z",
            "ends_at": "2026-01-01T10:00:00Z",
            "rrule": "FREQ=DAILY;COUNT=3",
            "rdates": ["2026-01-02T12:00:00Z"]
        }))
        .unwrap();
        assert_eq!(recurrence_ends_by(&event, &mut budget), Some(time("2026-01-03T10:00:00Z")));

        let single: CalendarEventIn = serde_json::from_value(serde_json::json!({
            "uid": "single-rdate",
            "starts_at": "2026-01-01T09:00:00Z",
            "ends_at": "2026-01-01T10:00:00Z",
            "rrule": "FREQ=DAILY;COUNT=1",
            "rdates": ["2026-01-05T11:00:00Z"]
        }))
        .unwrap();
        assert_eq!(recurrence_ends_by(&single, &mut budget), Some(time("2026-01-05T12:00:00Z")));

        let mut exhausted = 0;
        assert_eq!(recurrence_ends_by(&event, &mut exhausted), None);
    }
}
