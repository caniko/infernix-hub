use std::str::FromStr;

use chrono::{TimeDelta, Utc};
use contracts::*;
use serde_json::Value;
use sqlx::postgres::PgConnectOptions;
use uuid::Uuid;

use super::*;
use crate::mail::MailSyncState;
use crate::ports::*;

struct Unused;

macro_rules! unused_port {
    ($port:ident { $( $name:ident($($arg:ident: $ty:ty),*) -> $out:ty; )* } $(, $sync:ident() -> $result:ty)*) => {
        #[async_trait::async_trait]
        impl $port for Unused {
            $(async fn $name(&self, $($arg: $ty),*) -> $out {
                panic!("mail/calendar must not call {}", stringify!($name))
            })*
            $(fn $sync(&self) -> $result {
                panic!("mail/calendar must not call {}", stringify!($sync))
            })*
        }
    };
}

unused_port!(Paperclip {
    activity_companies() -> PortResult<Vec<PaperclipCompany>>;
    work_activity(_company: Uuid) -> PortResult<contracts::paperclip::CompanyActivity>;
    create_issue(_req: &IssueRequest) -> PortResult<ForeignRef>;
    create_approval(_req: &ApprovalRequest) -> PortResult<ForeignRef>;
    get_approval(_id: &str) -> PortResult<ApprovalView>;
}, board_url() -> Option<String>);
unused_port!(Windmill {
    run_generation(_job: &GenerationJob) -> PortResult<String>;
    schedule_publication(_timer: &PublicationTimer) -> PortResult<String>;
    job(_id: &str) -> PortResult<JobView>;
    cancel_job(_id: &str) -> PortResult<()>;
});
unused_port!(Comfy {
    upload(_url: &str, _name: &str, _mime: &str, _bytes: &[u8]) -> PortResult<()>;
    load(_url: &str) -> PortResult<EngineLoad>;
    subscribe(_url: &str, _client: &str, _tx: tokio::sync::mpsc::Sender<ProgressEvent>) -> PortResult<()>;
    outcome(_url: &str, _id: &str) -> PortResult<PromptOutcome>;
    fetch(_url: &str, _file: &OutputFile) -> PortResult<Vec<u8>>;
    cancel(_url: &str, _id: &str) -> PortResult<CancelOutcome>;
});
unused_port!(Publisher {
    submit(_req: &PublishRequest) -> PortResult<ProviderPost>;
    lookup(_account: &str, _key: &str) -> PortResult<Option<ProviderPost>>;
    reply(_req: &ReplyRequest) -> PortResult<ProviderPost>;
    lookup_reply(_account: &str, _key: &str) -> PortResult<Option<ProviderPost>>;
});
unused_port!(AssetStore {
    put(_sha: &str, _bytes: &[u8]) -> std::io::Result<String>;
    get(_key: &str) -> std::io::Result<Vec<u8>>;
    stage_reader(_sha: &str, _body: &mut (dyn tokio::io::AsyncRead + Unpin + Send), _limit: u64) -> std::io::Result<Box<dyn crate::ports::StagedAsset>>;
    open_verified(_key: &str, _sha: &str) -> std::io::Result<AssetReader>;
});
unused_port!(Assistant {
    reply(_context: &Value, _turns: &[AssistantTurn]) -> PortResult<AssistantReply>;
});
unused_port!(Humanizer {
    humanize(_req: HumanizeInput) -> PortResult<HumanizeOutput>;
});
unused_port!(GpuPeer {
    busy(_url: &str) -> PortResult<bool>;
});

fn user(name: &str) -> Actor {
    Actor { principal: Principal { id: Uuid::new_v4(), name: name.into(), role: Role::Operator }, correlation_id: None }
}

// Same opt-in convention as the repository's PostgreSQL journey tests.
pub(crate) async fn test_database() -> Option<(PgPool, PgPool, String)> {
    let url = std::env::var("HUB_TEST_DATABASE_URL").ok()?;
    let opts = PgConnectOptions::from_str(&url).unwrap();
    let admin = PgPool::connect_with(opts.clone()).await.unwrap();
    let database = format!("hub_test_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {database}")).execute(&admin).await.unwrap();
    let db = PgPool::connect_with(opts.database(&database)).await.unwrap();
    MIGRATOR.run(&db).await.unwrap();
    Some((db, admin, database))
}

pub(crate) fn test_hub(db: PgPool, config: HubConfig) -> Hub {
    let unused = Arc::new(Unused);
    Hub {
        db,
        config: Arc::new(config),
        paperclip: unused.clone(),
        windmill: unused.clone(),
        comfy: unused.clone(),
        publisher: unused.clone(),
        postiz_data: None,
        assets: unused.clone(),
        assistant: unused.clone(),
        humanizer: unused.clone(),
        gpu_peer: unused,
        channels: Default::default(),
        pipelines: Default::default(),
        topics: Default::default(),
        providers: Default::default(),
        notified: Default::default(),
        feeds: Default::default(),
        worker_enabled: Default::default(),
        worker_started_at: Default::default(),
        worker_last_tick: Default::default(),
        sync_health: Default::default(),
    }
}

#[tokio::test]
async fn mail_calendar_postgres() {
    let Some((db, admin, database)) = test_database().await else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let hub = test_hub(
        db.clone(),
        HubConfig {
            principal_owners: BTreeMap::from([("alice-login".into(), "alice".into()), ("bob-login".into(), "bob".into())]),
            ..Default::default()
        },
    );
    let system = Actor::system();
    let (alice, bob) = (user("alice-login"), user("bob-login"));
    let account = hub
        .upsert_mail_account_system(
            &system,
            "alice",
            &serde_json::from_str(r#"{"label":"test","provider":"imap","transport":"imap"}"#).unwrap(),
        )
        .await
        .unwrap();
    let now = chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let invoice = MailMessageIn {
        subject: "Invoice INV-104".into(),
        from_addr: "billing@example.com".into(),
        body_text: "EUR 49.99. Please pay by 2026-12-03.".into(),
        imap_location: Some(MailImapLocationIn { folder: "INBOX".into(), uidvalidity: 1, uid: 1 }),
        received_at: Some(now),
        ..Default::default()
    };
    let request = MailIngestRequest {
        account_id: account.id,
        messages: vec![invoice.clone(), MailMessageIn { subject: "Receipt order ORD-203".into(), imap_location: None, ..invoice }],
    };
    assert!(hub.list_mail_accounts(&bob).await.unwrap().is_empty());
    assert!(matches!(hub.ingest_mail_messages(&bob, &request).await, Err(DomainError::NotFound(_))));
    let mail_lease = hub.acquire_mail_sync_lease(&system, "alice", account.id, 60).await.unwrap().unwrap();
    assert!(hub.acquire_mail_sync_lease(&system, "alice", account.id, 60).await.unwrap().is_none());
    assert_eq!(hub.ingest_mail_messages_system(&system, "alice", mail_lease, &request).await.unwrap().inserted, 2);
    assert_eq!(hub.ingest_mail_messages(&alice, &request).await.unwrap().duplicates, 2);
    hub.update_mail_account_sync_state(&system, "alice", account.id, mail_lease, MailSyncState { status: "ok", cursor: None, error: None })
        .await
        .unwrap();
    hub.release_mail_sync_lease(&system, "alice", account.id, mail_lease).await.unwrap();
    let search = MailSearchQuery { q: Some("INV-104".into()), ..Default::default() };
    let messages = hub.list_mail_messages(&alice, &search).await.unwrap();
    assert_eq!(messages.len(), 1);
    let id = messages[0].id;
    assert!(matches!(hub.get_mail_message(&bob, id).await, Err(DomainError::NotFound(_))));
    assert!(matches!(hub.override_mail_triage(&bob, id, &MailTriageOverride::default()).await, Err(DomainError::NotFound(_))));
    assert!(matches!(
        hub.list_mail_messages(&bob, &MailSearchQuery { account_id: Some(account.id), ..Default::default() }).await,
        Err(DomainError::NotFound(_))
    ));
    assert_eq!(hub.get_mail_message(&alice, id).await.unwrap().analysis.entities.amounts[0].amount, "49.99");
    let overview = hub.mail_bi_overview(&alice).await.unwrap();
    assert_eq!(overview.recurring_vendors[0].message_count, 2);
    assert_eq!(overview.open_action_items.len(), 2);
    assert_eq!((overview.unread_signal_count, overview.recurring_vendor_count, overview.open_action_item_count), (2, 1, 2));
    assert_eq!(hub.mail_bi_overview(&bob).await.unwrap().total_count, 0);
    hub.override_mail_triage(&alice, id, &MailTriageOverride { classification: None, is_junk: Some(Some(true)) }).await.unwrap();
    assert!(hub.list_mail_messages(&alice, &search).await.unwrap().is_empty());
    let overview = hub.mail_bi_overview(&alice).await.unwrap();
    assert_eq!(
        (overview.unread_count, overview.unread_signal_count, overview.recurring_vendor_count, overview.open_action_item_count),
        (2, 1, 0, 1)
    );
    assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, true, None, &[]).await.unwrap().len(), 1);
    assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, None, &[]).await.unwrap().len(), 2);
    assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, Some(now - TimeDelta::seconds(1)), &[]).await.unwrap().len(), 2);
    assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, Some(now + TimeDelta::seconds(1)), &[]).await.unwrap().len(), 0);
    assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, None, &[account.id]).await.unwrap().len(), 0);
    let analysis = hub.get_mail_message(&alice, id).await.unwrap().analysis;
    for (attempts, delay) in [(1, 5), (2, 15), (3, 60), (4, 360), (5, 1440), (6, 1440)] {
        hub.record_mail_enrichment_failure(&system, "alice", id, "malformed output").await.unwrap();
        let retry: (i32, i32) = sqlx::query_as(
            "select enrichment_attempts,ceil(extract(epoch from enrichment_next_retry_at-now()) / 60)::int
             from mail_messages where id=$1",
        )
        .bind(id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(retry, (attempts, delay));
        assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, None, &[]).await.unwrap().len(), 1);
        if attempts < 6 {
            sqlx::query("update mail_messages set enrichment_next_retry_at=now() where id=$1").bind(id).execute(&db).await.unwrap();
            assert_eq!(hub.list_unenriched_mail(&system, "alice", 100, false, None, &[]).await.unwrap().len(), 2);
        }
    }
    assert_eq!(hub.get_mail_message(&alice, id).await.unwrap().analysis, analysis);
    assert!(matches!(hub.save_llm_analysis(&system, "bob", id, "local-test", &analysis).await, Err(DomainError::NotFound(_))));
    hub.save_llm_analysis(&system, "alice", id, "local-test", &analysis).await.unwrap();
    let reset: (i32, bool, bool) = sqlx::query_as(
        "select enrichment_attempts,enrichment_next_retry_at is null,enrichment_last_error is null from mail_messages where id=$1",
    )
    .bind(id)
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(reset, (0, true, true));
    assert_eq!(hub.get_mail_message(&alice, id).await.unwrap().analysis.user_override_junk, Some(true));
    hub.override_mail_triage(&alice, id, &MailTriageOverride { classification: None, is_junk: Some(None) }).await.unwrap();
    assert_eq!(hub.list_mail_messages(&alice, &search).await.unwrap().len(), 1);
    let digest = hub.create_mail_bi_digest(&alice, "day", now - TimeDelta::days(1), now + TimeDelta::days(1)).await.unwrap();
    assert_eq!(digest.metrics_json["total_count"], 2);
    assert_eq!(hub.create_mail_bi_digest(&alice, "day", now - TimeDelta::days(1), now + TimeDelta::days(1)).await.unwrap().id, digest.id);
    assert!(hub.list_mail_bi_digests(&bob).await.unwrap().is_empty());

    let mut source: CalendarSourceUpsert = serde_json::from_str(r#"{"label":"test","provider":"google_ics"}"#).unwrap();
    source.config_feed_digest = Some(crate::calendar::calendar_feed_digest(&["google_ics", "https://calendar.example/test.ics"]));
    let calendar = hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    assert!(matches!(hub.acquire_calendar_sync_lease(&system, "bob", calendar.id, 60).await, Err(DomainError::NotFound(_))));
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    let to = now + TimeDelta::days(4);
    let event: CalendarEventIn = serde_json::from_value(serde_json::json!({
        "uid":"test", "starts_at":now, "ends_at":now+TimeDelta::hours(1), "rrule":"FREQ=DAILY;COUNT=2",
    }))
    .unwrap();
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, Some("etag"), std::slice::from_ref(&event)).await.unwrap();
    assert!(hub.list_calendar_sources(&bob).await.unwrap().is_empty());
    assert!(hub.list_calendar_events(&bob, now, to).await.unwrap().is_empty());
    source.visibility = "shared".into();
    let shared = hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    assert!(shared.sync_etag.is_none());
    assert!(hub.list_calendar_events(&bob, now, to).await.unwrap().is_empty());
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, Some("etag"), std::slice::from_ref(&event)).await.unwrap();
    let visible = hub.list_calendar_events(&bob, now, to).await.unwrap();
    assert_eq!(visible.len(), 2);
    assert!(visible.iter().all(|row| row.visibility == "shared"));
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    hub.record_calendar_sync_error(&system, "alice", calendar.id, lease, "fetch incomplete").await.unwrap();
    let sources = hub.list_calendar_sources(&alice).await.unwrap();
    assert_eq!(sources[0].sync_etag.as_deref(), Some("etag"));
    assert_eq!(hub.calendar_agenda(&alice, now, to).await.unwrap().events.len(), 2);
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    let skipped = now + TimeDelta::days(1);
    let cancellation = CalendarEventIn {
        recurrence_id: skipped.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        starts_at: skipped,
        ends_at: skipped,
        status: "cancelled".into(),
        rrule: None,
        ..event.clone()
    };
    assert!(matches!(
        hub.replace_calendar_source_events(&system, "bob", calendar.id, lease, None, &[]).await,
        Err(DomainError::NotFound(_))
    ));
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, None, &[event.clone(), cancellation]).await.unwrap();
    let stored: String = sqlx::query_scalar("select visibility from calendar_events where source_id=$1 and recurrence_id=''")
        .bind(calendar.id)
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(stored, "shared");
    let shared_lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    source.visibility = "private".into();
    hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    assert!(hub.list_calendar_events(&bob, now, to).await.unwrap().is_empty());
    assert_eq!(hub.calendar_agenda(&alice, now, to).await.unwrap().events.len(), 1);
    assert!(matches!(
        hub.finish_calendar_sync(&system, "alice", calendar.id, shared_lease, true, None).await,
        Err(DomainError::Conflict { code: "calendar_sync_lease", .. }),
    ));
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, None, &[]).await.unwrap();
    assert!(hub.calendar_agenda(&alice, now, to).await.unwrap().events.is_empty());

    // A legacy private snapshot has no verifiable feed identity to share.
    source.config_feed_digest = None;
    hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, Some("legacy"), &[event]).await.unwrap();
    assert_eq!(hub.list_calendar_events(&alice, now, to).await.unwrap().len(), 2);
    source.visibility = "shared".into();
    let shared = hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    assert!(shared.sync_etag.is_none());
    assert!(hub.list_calendar_events(&bob, now, to).await.unwrap().is_empty());

    drop(hub);
    db.close().await;
    sqlx::query(&format!("drop database {database} with (force)")).execute(&admin).await.unwrap();
}

#[tokio::test]
async fn calendar_reconciliation_revokes_lease_and_owner_and_shared_visibility() {
    let Some((db, admin, database)) = test_database().await else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let hub = test_hub(db.clone(), HubConfig::default());
    let system = Actor::system();
    let (alice, bob) = (user("alice"), user("bob"));
    let mut source: CalendarSourceUpsert =
        serde_json::from_str(r#"{"label":"shared-feed","provider":"ics_url","visibility":"shared"}"#).unwrap();
    let other = CalendarSourceUpsert { label: "retained-feed".into(), ..source.clone() };
    hub.reconcile_calendar_sources(&system, [("alice", source.clone()), ("bob", other.clone())], true).await.unwrap();
    let calendar = hub.calendar_source_system(&system, "alice", &source.label).await.unwrap();
    let from = "2026-04-02T00:00:00Z".parse::<chrono::DateTime<Utc>>().unwrap();
    let to = from + TimeDelta::days(4);
    let rdate_only: CalendarEventIn = serde_json::from_value(serde_json::json!({
        "uid":"rdate", "starts_at":"2026-04-20T09:00:00Z", "ends_at":"2026-04-20T10:00:00Z",
        "rdates":["2026-04-03T09:00:00Z","2026-04-04T09:00:00Z","2026-04-04T09:00:00Z/2026-04-04T12:00:00Z"],
        "exdates":["2026-04-03T09:00:00Z"]
    }))
    .unwrap();
    let all_day: CalendarEventIn = serde_json::from_value(serde_json::json!({
        "uid":"all-day", "starts_at":"2026-04-01T00:00:00Z", "ends_at":"2026-04-02T00:00:00Z",
        "all_day":true,"dtstart_tz":"America/Los_Angeles", "rrule":"FREQ=DAILY;COUNT=4"
    }))
    .unwrap();
    let cancellation = CalendarEventIn {
        recurrence_id: "2026-04-02".into(),
        starts_at: from,
        ends_at: from,
        status: "cancelled".into(),
        rrule: None,
        ..all_day.clone()
    };
    let moved = CalendarEventIn {
        recurrence_id: "2026-04-03".into(),
        starts_at: to + TimeDelta::days(1),
        ends_at: to + TimeDelta::days(2),
        rrule: None,
        ..all_day.clone()
    };
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    let snapshot = [rdate_only, all_day, cancellation, moved];
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, Some("tag"), &snapshot).await.unwrap();
    let expected = [("all-day", "2026-04-04"), ("rdate", "2026-04-04T09:00:00+00:00")];
    for reader in [&alice, &bob] {
        let visible = hub.list_calendar_events(reader, from, to).await.unwrap();
        assert_eq!(visible.iter().map(|row| (row.event.uid.as_str(), row.event.recurrence_id.as_str())).collect::<Vec<_>>(), expected);
        assert_eq!(visible[1].event.ends_at - visible[1].event.starts_at, TimeDelta::hours(3));
    }

    hub.reconcile_calendar_sources(&system, [], false).await.unwrap();
    assert!(hub.calendar_source_system(&system, "alice", &source.label).await.unwrap().enabled);
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    hub.reconcile_calendar_sources(&system, [("bob", other.clone())], true).await.unwrap();
    assert!(hub.calendar_source_system(&system, "bob", &other.label).await.unwrap().enabled);
    assert!(hub.list_calendar_sources(&alice).await.unwrap().iter().any(|source| source.id == calendar.id && !source.enabled));
    assert!(hub.list_calendar_sources(&bob).await.unwrap().iter().all(|source| source.id != calendar.id));
    for reader in [&alice, &bob] {
        assert!(hub.list_calendar_events(reader, from, to).await.unwrap().is_empty());
    }
    assert!(matches!(
        hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, None, &[]).await,
        Err(DomainError::Conflict { code: "calendar_sync_lease", .. }),
    ));
    hub.reconcile_calendar_sources(&system, [("alice", source.clone())], false).await.unwrap();
    let fresh_lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    assert!(matches!(
        hub.finish_calendar_sync(&system, "alice", calendar.id, lease, true, None).await,
        Err(DomainError::Conflict { code: "calendar_sync_lease", .. }),
    ));
    let reenabled = hub.calendar_source_system(&system, "alice", &source.label).await.unwrap();
    assert!(reenabled.last_sync_at.is_none());
    assert_eq!(reenabled.event_count, 0);
    assert!(hub.list_calendar_events(&bob, from, to).await.unwrap().is_empty());
    hub.replace_calendar_source_events(&system, "alice", calendar.id, fresh_lease, Some("tag"), &snapshot).await.unwrap();
    assert_eq!(hub.list_calendar_events(&bob, from, to).await.unwrap().len(), 2);
    source.enabled = false;
    hub.reconcile_calendar_sources(&system, [("alice", source.clone())], true).await.unwrap();
    assert!(hub.list_calendar_events(&alice, from, to).await.unwrap().is_empty());
    source.enabled = true;
    hub.reconcile_calendar_sources(&system, [("alice", source.clone())], true).await.unwrap();
    assert!(hub.list_calendar_events(&bob, from, to).await.unwrap().is_empty());
    hub.reconcile_calendar_sources(&system, [], true).await.unwrap();
    assert!(hub.list_calendar_events(&bob, from, to).await.unwrap().is_empty());
    assert!(!hub.calendar_source_system(&system, "alice", &source.label).await.unwrap().enabled);
    drop(hub);
    db.close().await;
    sqlx::query(&format!("drop database {database} with (force)")).execute(&admin).await.unwrap();
}

#[tokio::test]
async fn expired_series_do_not_fill_the_agenda_but_moved_and_overlapping_occurrences_survive() {
    let Some((db, admin, database)) = test_database().await else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let hub = test_hub(db.clone(), HubConfig::default());
    let (system, alice) = (Actor::system(), user("alice"));
    let source = serde_json::from_str(r#"{"label":"finite","provider":"ics_url"}"#).unwrap();
    let calendar = hub.upsert_calendar_source_system(&system, "alice", &source).await.unwrap();
    let lease = hub.acquire_calendar_sync_lease(&system, "alice", calendar.id, 60).await.unwrap().unwrap();
    let from = "2026-04-02T00:00:00Z".parse::<chrono::DateTime<Utc>>().unwrap();
    let historical = from - TimeDelta::days(30);
    let base: CalendarEventIn = serde_json::from_value(serde_json::json!({
        "uid":"expired-0", "starts_at":historical, "ends_at":historical+TimeDelta::hours(1),
        "rrule":"FREQ=DAILY;UNTIL=20260304T000000Z",
    }))
    .unwrap();
    let mut events: Vec<_> = (0..5001)
        .map(|i| CalendarEventIn {
            uid: format!("expired-{i}"),
            rrule: if i % 2 == 0 { base.rrule.clone() } else { None },
            rdates: vec![historical.to_rfc3339()],
            ..base.clone()
        })
        .collect();
    events.push(CalendarEventIn {
        recurrence_id: historical.to_rfc3339(),
        starts_at: from + TimeDelta::hours(3),
        ends_at: from + TimeDelta::hours(4),
        rrule: None,
        ..base.clone()
    });
    events.push(CalendarEventIn {
        uid: "overlap".into(),
        ends_at: historical + TimeDelta::days(2),
        rrule: Some("FREQ=DAILY;UNTIL=20260401T000000Z".into()),
        ..base.clone()
    });
    for (uid, rrule, end_hour) in [("period", None, 1), ("rule-and-period", base.rrule.clone(), 2)] {
        events.push(CalendarEventIn {
            uid: uid.into(),
            rrule,
            rdates: vec![format!("{}/{}", (from - TimeDelta::hours(3)).to_rfc3339(), (from + TimeDelta::hours(end_hour)).to_rfc3339())],
            ..base.clone()
        });
    }
    hub.replace_calendar_source_events(&system, "alice", calendar.id, lease, None, &events).await.unwrap();
    let agenda = hub.list_calendar_events(&alice, from, from + TimeDelta::days(1)).await.unwrap();
    assert_eq!(
        agenda.iter().map(|row| row.event.uid.as_str()).collect::<std::collections::BTreeSet<_>>(),
        ["overlap", "expired-0", "period", "rule-and-period"].into_iter().collect()
    );
    for (uid, end) in
        [("overlap", from + TimeDelta::days(1)), ("period", from + TimeDelta::hours(1)), ("rule-and-period", from + TimeDelta::hours(2))]
    {
        assert_eq!(agenda.iter().find(|row| row.event.uid == uid).unwrap().event.ends_at, end);
    }
    drop(hub);
    db.close().await;
    sqlx::query(&format!("drop database {database} with (force)")).execute(&admin).await.unwrap();
}

#[tokio::test]
async fn mail_search_matches_websearch_and_literal_substrings_with_filters() {
    let Some((db, admin, database)) = test_database().await else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let hub = test_hub(db.clone(), HubConfig::default());
    let (system, alice) = (Actor::system(), user("alice"));
    let mut input: MailAccountUpsert = serde_json::from_str(r#"{"label":"main","provider":"imap","transport":"imap"}"#).unwrap();
    let main = hub.upsert_mail_account_system(&system, "alice", &input).await.unwrap();
    input.label = "other".into();
    input.provider = "gmail".into();
    let other = hub.upsert_mail_account_system(&system, "alice", &input).await.unwrap();
    let now = Utc::now();
    let message = |subject: &str, body: &str, days| MailMessageIn {
        subject: subject.into(),
        body_text: body.into(),
        received_at: Some(now - TimeDelta::days(days)),
        ..Default::default()
    };
    for (account_id, messages) in [
        (
            main.id,
            vec![
                message("first", "alpha literal%_!tail omega", 0),
                message("second", "alpha literalXYZtail omega blocked", 1),
                message("third", "alpha literal%_!tail omega blocked", 2),
            ],
        ),
        (other.id, vec![message("other provider", "alpha literal%_!tail omega", 3)]),
    ] {
        assert_eq!(
            hub.ingest_mail_messages(&alice, &MailIngestRequest { account_id, messages }).await.unwrap().inserted,
            if account_id == main.id { 3 } else { 1 }
        );
    }
    let mut query = MailSearchQuery { account_id: Some(main.id), provider: Some("imap".into()), ..Default::default() };
    let list = hub.list_mail_messages(&alice, &query).await.unwrap();
    assert_eq!(list.iter().map(|message| message.subject.as_str()).collect::<Vec<_>>(), ["first", "second", "third"]);
    query.q = Some("  ".into());
    assert_eq!(hub.list_mail_messages(&alice, &query).await.unwrap(), list);
    query.q = Some("alpha omega -blocked".into());
    assert_eq!(hub.list_mail_messages(&alice, &query).await.unwrap()[0].id, list[0].id);
    assert_eq!(hub.list_mail_messages(&alice, &query).await.unwrap().len(), 1);
    for needle in ["ral%_!ta", "%", "_", "!"] {
        query.q = Some(needle.into());
        let found = hub.list_mail_messages(&alice, &query).await.unwrap();
        assert_eq!(found.iter().map(|message| message.id).collect::<Vec<_>>(), [list[0].id, list[2].id]);
    }
    hub.override_mail_triage(
        &alice,
        list[2].id,
        &MailTriageOverride { classification: Some(Some("invoice".into())), is_junk: Some(Some(true)) },
    )
    .await
    .unwrap();
    query.classification = Some("invoice".into());
    assert!(hub.list_mail_messages(&alice, &query).await.unwrap().is_empty());
    query.include_junk = true;
    assert_eq!(hub.list_mail_messages(&alice, &query).await.unwrap()[0].id, list[2].id);
    query.provider = Some("gmail".into());
    assert!(hub.list_mail_messages(&alice, &query).await.unwrap().is_empty());

    // Keyset pagination: stable tie-breaking on identical received_at, zero drift on concurrent inserts,
    // and rejection of malformed/cross-collection/offset-combined cursors.
    let same_ts = now - TimeDelta::minutes(10);
    let tied_messages: Vec<_> = (0..3)
        .map(|i| MailMessageIn {
            message_id_header: Some(format!("<tied-{i}@example.test>")),
            subject: format!("tied-{i}"),
            body_text: format!("tied body {i}"),
            received_at: Some(same_ts),
            ..Default::default()
        })
        .collect();
    assert_eq!(
        hub.ingest_mail_messages(&alice, &MailIngestRequest { account_id: main.id, messages: tied_messages }).await.unwrap().inserted,
        3
    );
    let base_query = MailSearchQuery { account_id: Some(main.id), include_junk: true, limit: Some(2), ..Default::default() };
    let expected_ids: Vec<Uuid> = hub
        .list_mail_messages(
            &alice,
            &MailSearchQuery { account_id: Some(main.id), include_junk: true, limit: Some(20), ..Default::default() },
        )
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    assert_eq!(expected_ids.len(), 6);

    let p1 = hub.list_mail_messages_page(&alice, &base_query).await.unwrap();
    assert_eq!(p1.items.iter().map(|m| m.id).collect::<Vec<_>>(), expected_ids[0..2]);
    let c1 = p1.next_cursor.clone().expect("page 1 cursor");

    // Ingest a brand-new message newer than page 1 while paginating.
    let newest = MailMessageIn {
        message_id_header: Some("<newest-mid-scroll@example.test>".into()),
        subject: "newest-mid-scroll".into(),
        body_text: "fresh body".into(),
        received_at: Some(now + TimeDelta::minutes(5)),
        ..Default::default()
    };
    assert_eq!(
        hub.ingest_mail_messages(&alice, &MailIngestRequest { account_id: main.id, messages: vec![newest] }).await.unwrap().inserted,
        1
    );

    let mut seen = p1.items.iter().map(|m| m.id).collect::<Vec<_>>();
    let mut cursor = Some(c1.clone());
    while let Some(next) = cursor {
        let page = hub.list_mail_messages_page(&alice, &MailSearchQuery { cursor: Some(next), ..base_query.clone() }).await.unwrap();
        seen.extend(page.items.iter().map(|m| m.id));
        cursor = page.next_cursor;
    }
    assert_eq!(seen, expected_ids, "keyset pagination must neither duplicate nor skip across tied timestamps or concurrent inserts");

    // Reject invalid cursor, wrong collection cursor, and cursor + non-zero offset.
    for bad in [
        MailSearchQuery { cursor: Some("not-a-cursor".into()), ..base_query.clone() },
        MailSearchQuery { cursor: Some(c1.replacen("mail/", "content/", 1)), ..base_query.clone() },
        MailSearchQuery { cursor: Some(c1), offset: Some(1), ..base_query.clone() },
    ] {
        assert!(matches!(hub.list_mail_messages_page(&alice, &bad).await, Err(DomainError::Invalid { .. })));
    }

    drop(hub);
    db.close().await;
    sqlx::query(&format!("drop database {database} with (force)")).execute(&admin).await.unwrap();
}
