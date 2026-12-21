use std::collections::BTreeSet;

use chrono::{Duration, Utc};
use contracts::{Role, recovery::*};
use domain::{Hub, MIGRATOR, providers::recovery, sqlx};
use fleetix_hubd::bootstrap::{self, Settings};
use futures_util::TryStreamExt;
use reqwest::{Client, Response};
use serde_json::{Value, json};
use uuid::Uuid;

const PRESENCE: &str = "providers/antigravity/presence";
const ACCOUNTS: &str = "providers/antigravity/accounts";
const QUEUE: &str = "me/recovery/queue";
const CLEAR: &str = "providers/antigravity/recovery/clear-suspension";

struct Test {
    admin: sqlx::PgPool,
    name: String,
    settings: Settings,
    url: String,
    hub: Hub,
    server: tokio::task::JoinHandle<()>,
    http: Client,
}

async fn serve(settings: &Settings) -> (String, Hub, tokio::task::JoinHandle<()>) {
    let (state, _) = bootstrap::build(settings).await.unwrap();
    let hub = state.hub.clone();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, fleetix_hubd::router(state)).await.unwrap() });
    (url, hub, server)
}

impl Test {
    async fn new() -> Option<Self> {
        let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
            eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed recovery test");
            return None;
        };
        let admin = sqlx::PgPool::connect(&base).await.unwrap();
        let name = format!("recovery_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
        let mut dburl = reqwest::Url::parse(&base).unwrap();
        dburl.set_path(&format!("/{name}"));
        let mut settings = Settings::fixture(dburl.as_str(), "127.0.0.1:0");
        settings.asset_dir = std::env::temp_dir().join(&name);
        settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
        settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
        std::fs::create_dir_all(&settings.asset_dir).unwrap();
        let owners = settings.asset_dir.join("owners.json");
        std::fs::write(&owners, r#"{"alice":"alice","bob":"bob","tray":"alice"}"#).unwrap();
        settings.principal_owners_config = Some(owners);
        let (url, hub, server) = serve(&settings).await;
        for (principal, role) in [
            ("collector", Role::Collector),
            ("ungranted", Role::Collector),
            ("alice", Role::Member),
            ("bob", Role::Member),
            ("tray", Role::RecoveryTray),
            ("operator", Role::Operator),
            ("agent", Role::Agent),
        ] {
            domain::system::issue_token(&hub.db, principal, role, Some(principal.into())).await.unwrap();
        }
        sqlx::raw_sql("delete from model_accounts where provider_id='antigravity';
            insert into model_source_grants(id,principal_name,host,unix_user,provider_ids)
             select gen_random_uuid(),'collector',host,owner,'[\"antigravity\"]' from (values
                ('one','alice'),('two','alice'),('three','alice'),('four','alice'),('private','bob')) s(host,owner);
            insert into model_accounts(provider_id,id,source_account_id,display_name)
             select 'antigravity',id,id,id from unnest(array['a','b','c','d','e','f','g','h','i','j','k']) id;
            insert into model_quota_latest(provider_id,account_id,window_key,label,remaining_percent,resets_at,observed_at,observation_state)
             select 'antigravity',id,key,key,case when id in ('a','b','c') and key='gemini-5h' then 0 else 50 end,
                    now()+interval '3 hours',now()-interval '2 minutes','measured'
             from model_accounts cross join unnest(array['gemini-5h','gemini-weekly']) key where provider_id='antigravity';")
            .execute(&hub.db).await.unwrap();
        Some(Self { admin, name, settings, url, hub, server, http: Client::new() })
    }

    async fn restart(&mut self) {
        self.server.abort();
        self.hub.db.close().await;
        (self.url, self.hub, self.server) = serve(&self.settings).await;
    }

    async fn finish(self) {
        self.server.abort();
        self.hub.db.close().await;
        sqlx::query(&format!("drop database {} with (force)", self.name)).execute(&self.admin).await.unwrap();
        std::fs::remove_dir_all(self.settings.asset_dir).unwrap();
    }

    async fn sql(&self, query: &str) {
        sqlx::raw_sql(query).execute(&self.hub.db).await.unwrap();
    }
    async fn reservations(&self) -> Vec<String> {
        sqlx::query_scalar("select account_id from provider_account_reservations order by account_id")
            .fetch_all(&self.hub.db)
            .await
            .unwrap()
    }
    async fn post(&self, user: &str, path: &str, body: Value) -> Response {
        self.http.post(format!("{}/{path}", self.url)).bearer_auth(user).json(&body).send().await.unwrap()
    }
    async fn get(&self, user: &str, path: &str) -> Response {
        self.http.get(format!("{}/{path}", self.url)).bearer_auth(user).send().await.unwrap()
    }
    async fn observe(&self, p: Value) {
        self.post("collector", PRESENCE, p).await.error_for_status().unwrap();
    }
    async fn queue(&self) -> RecoveryQueue {
        self.get("alice", QUEUE).await.error_for_status().unwrap().json().await.unwrap()
    }
    async fn next(&self) -> RecoveryTask {
        self.queue().await.next_actionable_task.unwrap()
    }
    async fn call(&self, t: &RecoveryTask, op: &str, body: Value) -> Decision {
        self.post("alice", &path(t, op), body).await.error_for_status().unwrap().json().await.unwrap()
    }
    async fn start(&self, t: &RecoveryTask) -> RecoveryTask {
        self.call(t, "start", json!({})).await.task
    }
    async fn action(&self, t: &RecoveryTask, body: Value) -> Decision {
        self.call(t, "action", body).await
    }
    async fn complete(&self, t: &RecoveryTask, outcome: &str, actual: &str) -> Decision {
        self.call(t, "complete", report(t, outcome, actual)).await
    }
    async fn inspector(&self, id: &str) -> Value {
        let rows: Vec<Value> = self.get("operator", ACCOUNTS).await.error_for_status().unwrap().json().await.unwrap();
        rows.iter().find(|row| row["id"] == id).unwrap()["sign_in_recovery"].clone()
    }
}

fn path(t: &RecoveryTask, op: &str) -> String {
    format!("me/recovery/tasks/{}/{op}", t.id)
}
fn report(t: &RecoveryTask, outcome: &str, actual: &str) -> Value {
    json!({"lease_id":t.lease_id.unwrap_or_default(),"host":t.host,"unix_user":t.unix_user,"outcome":outcome,"expected_account":t.expected_account,
        "matched_expected": t.expected_account.as_deref() == Some(actual),
        "signed_in_account":actual,"keyring_state":"unlocked","neon_quota":quota(0.7,0.5)})
}
fn quota(short: f64, weekly: f64) -> Value {
    json!({"state":if short == 0. || weekly == 0. {"exhausted"} else {"available"},
        "gemini_5h":{"remaining_fraction":short,"reset_time":Utc::now()+Duration::hours(2)},
        "gemini_weekly":{"remaining_fraction":weekly,"reset_time":Utc::now()+Duration::days(2)}})
}
fn presence(host: &str, account: &str) -> Value {
    json!({"schema_version":1,"provider_id":"antigravity","host":host,"unix_user":if host == "private" {"bob"} else {"alice"},
        "observed_at":Utc::now(),"agy_installed":true,"keyring_state":"unlocked","auth_state":"authenticated","signed_in_account":account})
}

#[tokio::test]
async fn concurrent_exhaustions_serialize_approval_across_restart_and_handoff() {
    let Some(mut h) = Test::new().await else { return };
    tokio::join!(h.observe(presence("one", "a")), h.observe(presence("two", "b")), h.observe(presence("three", "c")));
    let queue = h.queue().await;
    assert_eq!(queue.tasks.len(), 3);
    assert_eq!(queue.tasks.iter().map(|t| t.host.as_str()).collect::<BTreeSet<_>>(), BTreeSet::from(["one", "two", "three"]));
    assert_eq!(queue.tasks.iter().map(|t| t.queue_position.unwrap()).collect::<Vec<_>>(), [1, 2, 3]);
    assert!(queue.tasks.iter().all(|t| t.trigger == Trigger::QuotaExhaustedSwitch
        && t.auth_state == AuthState::Authenticated
        && t.quota_state == QuotaState::Exhausted));
    assert_eq!(h.reservations().await, ["d", "e", "f"]);
    for t in &queue.tasks {
        assert!(t.quota_reset_at.is_some());
        assert_eq!(t.recommended_quota.weekly_remaining_percent, Some(50.));
        assert!(t.eligible_overrides.contains(&"g".to_owned()));
        assert!(t.eligible_overrides.iter().all(|id| !matches!(id.as_str(), "d" | "e" | "f")));
    }
    let paths: Vec<_> = queue.tasks.iter().map(|t| path(t, "start")).collect();
    let (a, b, c) =
        tokio::join!(h.post("alice", &paths[0], json!({})), h.post("alice", &paths[1], json!({})), h.post("alice", &paths[2], json!({})));
    assert_eq!([a.status().as_u16(), b.status().as_u16(), c.status().as_u16()], [200, 409, 409]);
    let mut lease = a.json::<Decision>().await.unwrap().task;
    h.restart().await;
    let reopened = h.queue().await;
    assert_eq!(reopened.tasks[0], lease);
    assert!(reopened.next_actionable_task.is_none());
    assert!(reopened.tasks[1..].iter().all(|t| t.recovery_state == RecoveryState::Queued));
    assert_eq!(h.reservations().await, ["d", "e", "f"]);
    for i in 0..3 {
        let result = h.complete(&lease, "verified", lease.expected_account.as_ref().unwrap()).await;
        assert_eq!(result.task.recovery_state, RecoveryState::Authenticated);
        if i < 2 {
            let next = result.next_actionable_task.unwrap();
            assert_eq!(next.id, queue.tasks[i + 1].id);
            lease = h.start(&next).await;
        } else {
            assert!(result.next_actionable_task.is_none());
        }
    }
    assert!(h.reservations().await.is_empty());
    assert!(h.queue().await.tasks.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn ranking_uses_reset_then_effective_capacity_then_id_and_protects_coverage() {
    let Some(h) = Test::new().await else { return };
    h.sql("update model_quota_latest set resets_at=now()+interval '10 minutes' where account_id in ('d','e','f','g','h','i','j','k') and window_key='gemini-weekly';
        update model_quota_latest set remaining_percent=90 where account_id='e';
        update model_quota_latest set remaining_percent=95,resets_at=now()+interval '20 minutes' where account_id='g';
        update model_accounts set tier_multiplier=2 where id='f';
        update model_quota_latest set stale=true where account_id='h' and window_key='gemini-5h';
        update model_quota_latest set resets_at=null where account_id='i' and window_key='gemini-weekly';
        update model_accounts set enabled=false where id='j';
        delete from model_quota_latest where account_id='k' and window_key='gemini-5h';").await;
    let mut offline = presence("four", "f");
    offline["reachable"] = json!(false);
    h.observe(offline).await;
    h.observe(presence("one", "a")).await;
    let t = h.next().await;
    assert_eq!(t.recommended_account_id.as_deref(), Some("e"));
    assert!(t.coverage_gaps.iter().any(|g| g.host == "four" && g.reason == "offline_host" && g.last_known_account.as_deref() == Some("f")));
    assert!(t.coverage_gaps.iter().any(|g| g.host == "two" && g.reason == "missing_presence"));
    assert!(!t.coverage_gaps.iter().any(|g| g.unix_user == "bob"));
    for id in ["f", "h", "i", "j", "k", "a"] {
        assert_eq!(h.post("alice", &path(&t, "action"), json!({"action":"override_account","account_id":id})).await.status(), 409);
    }
    assert_eq!(h.reservations().await, ["e"]);
    h.action(&t, json!({"action":"override_account","account_id":"g"})).await;
    assert_eq!(h.reservations().await, ["g"]);
    h.observe(presence("four", "d")).await;
    h.observe(presence("two", "b")).await;
    assert_eq!(h.reservations().await, ["f", "g"]);
    h.sql(
        "update model_accounts set tier_multiplier=1.8 where id='f';
        update model_quota_latest set stale=true where account_id='g';
        update model_quota_latest set remaining_percent=50 where account_id='b'",
    )
    .await;
    assert_eq!(h.next().await.recommended_account_id.as_deref(), Some("e"));
    let inspection = h.inspector("a").await;
    assert_eq!(inspection["auth_state"], "authenticated");
    assert_eq!(inspection["quota_state"], "exhausted");
    assert_eq!(inspection["suggested_replacement"], "e");
    assert_eq!(inspection["active_workstations"][0]["host"], "one");
    assert!(inspection["history"].as_array().unwrap().iter().any(|e| e["event_type"] == "account_overridden"));
    assert!(inspection["history"][0]["task"]["coverage_gaps"].as_array().unwrap().iter().any(|g| g["unix_user"] == "bob"));
    h.finish().await;
}

#[tokio::test]
async fn equal_effective_capacity_breaks_ties_by_id_and_snooze_uses_the_empty_window() {
    let Some(h) = Test::new().await else { return };
    h.sql(
        "update model_accounts set tier_multiplier=2 where id='d';
        update model_quota_latest set remaining_percent=100 where account_id='e'",
    )
    .await;
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(0.5, 0.);
    let reset = p["neon_quota"]["gemini_weekly"]["reset_time"].clone();
    h.observe(p).await;
    let task = h.next().await;
    assert_eq!(task.recommended_account_id.as_deref(), Some("d"));
    assert_eq!(json!(task.quota_reset_at), reset);
    h.finish().await;
}

#[tokio::test]
async fn waiting_does_not_block_reachable_work_and_quota_ingest_releases_obsolete_claims() {
    let Some(h) = Test::new().await else { return };
    h.sql("update model_quota_latest set remaining_percent=0 where provider_id='antigravity' and window_key='gemini-5h'").await;
    h.observe(presence("one", "a")).await;
    let q = h.queue().await;
    assert!(q.next_actionable_task.is_none());
    assert_eq!(q.tasks[0].wait_reason, Some(WaitReason::AllAccountsExhausted));
    let reset: chrono::DateTime<Utc> =
        sqlx::query_scalar("select min(resets_at) from model_quota_latest where provider_id='antigravity' and remaining_percent=0")
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(q.tasks[0].resume_after, Some(reset));
    assert!(h.reservations().await.is_empty());
    h.sql("update model_quota_latest set remaining_percent=50 where account_id in ('d','e'); update provider_account_presence set last_seen_at=now()-interval '6 minutes'").await;
    h.observe(presence("two", "b")).await;
    let q = h.queue().await;
    assert_eq!(q.tasks[1].wait_reason, Some(WaitReason::OfflineHost));
    assert!(q.tasks[0].coverage_gaps.iter().any(|g| g.host == "one" && g.reason == "stale_presence"));
    assert_eq!(q.next_actionable_task.unwrap().host, "two");
    let mut p = presence("one", "a");
    p["keyring_state"] = json!("locked");
    h.observe(p).await;
    assert_eq!(h.queue().await.tasks[1].wait_reason, Some(WaitReason::KeyringLocked));
    h.observe(presence("one", "a")).await;
    assert_eq!(h.next().await.host, "one");
    let now = Utc::now();
    let samples:Vec<_> = ["gemini-5h","gemini-weekly"].into_iter().map(|key| json!({"account_id":"a","window":{"window_key":key,"label":key,
        "unit":"percent","remaining_percent":75.0,"resets_at":now+Duration::hours(3),"observation_state":"measured","observed_at":now},"observed_at":now})).collect();
    let batch = json!({"provider_id":"antigravity","provider_label":"Antigravity","provider_family":"antigravity","source_host":"one","source_user":"alice",
        "collected_at":now,"quota_samples":samples});
    h.post("operator", "providers/antigravity/observations", batch).await.error_for_status().unwrap();
    assert_eq!(h.reservations().await, ["d"]);
    assert_eq!(h.next().await.host, "two");
    assert_eq!(h.inspector("a").await["history"][0]["event_type"], "recovered_automatically");
    let mut p = presence("two", "b");
    p["neon_quota"] = quota(0.5, 0.5);
    h.observe(p).await;
    assert!(h.queue().await.tasks.is_empty());
    assert!(h.reservations().await.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn operator_sees_both_claims_and_fast_clock_does_not_fence_completion() {
    let Some(h) = Test::new().await else { return };
    let mut p = presence("one", "a");
    p["observed_at"] = json!(Utc::now() + Duration::seconds(45));
    h.observe(p).await;
    h.observe(presence("two", "a")).await;
    let rows = h.inspector("a").await;
    let open = rows["open_tasks"].as_array().unwrap();
    assert_eq!(open.len(), 2);
    assert_eq!(open[0]["host"], "one");
    assert_eq!(open[1]["host"], "two");
    assert_ne!(open[0]["recommended_account_id"], open[1]["recommended_account_id"]);
    let lease = h.start(&h.next().await).await;
    let done = h.complete(&lease, "verified", "d").await;
    assert_eq!(done.task.recovery_state, RecoveryState::Authenticated);
    assert_eq!(h.next().await.host, "two");
    assert_eq!(h.inspector("a").await["open_tasks"].as_array().unwrap().len(), 1);
    h.finish().await;
}

#[tokio::test]
async fn mismatch_refreshes_both_quota_windows_without_binding_before_consent() {
    let Some(mut h) = Test::new().await else { return };
    h.sql("delete from model_quota_latest where account_id='g'").await;
    h.observe(presence("one", "a")).await;
    let lease = h.start(&h.next().await).await;
    let mismatch = h.complete(&lease, "account_mismatch", "g").await;
    assert!(mismatch.task.actual_account_conflict_free);
    h.restart().await;
    assert_eq!(h.inspector("a").await["active_workstations"][0]["host"], "one");
    assert_eq!(h.inspector("g").await["quota_state"], "available");
    assert_eq!(h.inspector("g").await["active_workstations"], json!([]));
    let done = h.action(&lease, json!({"action":"accept_actual_account"})).await;
    assert_eq!(done.task.verified_quota.weekly_remaining_percent, Some(50.));
    assert_eq!(done.task.verified_quota.remaining_5h_percent, Some(70.));
    assert_eq!(h.inspector("g").await["active_workstations"][0]["host"], "one");
    h.finish().await;
}

#[tokio::test]
async fn mismatches_are_explicit_and_never_steal_another_workstations_claim() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let t = h.start(&h.next().await).await;
    let wrong = h.complete(&t, "verified", "e").await;
    assert_eq!(wrong.task.failure_code, Some(FailureCode::AccountMismatch));
    assert_eq!(wrong.task.actual_signed_in_account.as_deref(), Some("e"));
    assert!(!wrong.task.actual_account_conflict_free);
    assert!(!wrong.task.actions.iter().any(|a| a == "accept_actual_account"));
    assert_eq!(h.post("alice", &path(&t, "action"), json!({"action":"accept_actual_account"})).await.status(), 409);
    assert_eq!(h.reservations().await, ["d", "e"]);
    let retry = h.action(&t, json!({"action":"retry"})).await.task;
    assert_eq!(retry.expected_account.as_deref(), Some("d"));
    let t = h.start(&retry).await;
    // The workstation timer can report a replacement before the browser
    // verifier submits its receipt. It cannot consume the active lease.
    h.observe(presence("one", "g")).await;
    assert!(h.queue().await.tasks.iter().any(|task| task.lease_id == t.lease_id));
    let mismatch = h.complete(&t, "account_mismatch", "g").await;
    assert!(mismatch.task.actual_account_conflict_free);
    assert!(mismatch.task.actions.iter().any(|a| a == "accept_actual_account"));
    let accepted = h.action(&t, json!({"action":"accept_actual_account"})).await;
    assert_eq!(accepted.task.closed_reason.as_deref(), Some("accepted_actual_account"));
    assert_eq!(accepted.task.quota_state, QuotaState::Available);
    assert_eq!(accepted.next_actionable_task.unwrap().host, "two");
    assert_eq!(h.reservations().await, ["e"]);
    assert_eq!(h.inspector("g").await["active_workstations"][0]["host"], "one");
    h.finish().await;
}

#[tokio::test]
async fn cancellation_expiry_deferral_and_suspension_lockout() {
    let Some(mut h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let t = h.start(&h.next().await).await;
    let cancelled = h.complete(&t, "approval_cancelled", "a").await.task;
    assert_eq!(cancelled.recovery_state, RecoveryState::ActionRequired);
    assert_eq!(cancelled.recommended_account_id, t.recommended_account_id);
    let new = h.start(&cancelled).await;
    assert_ne!(new.lease_id, t.lease_id);
    assert_eq!(h.post("alice", &path(&t, "complete"), report(&t, "verified", "d")).await.status(), 409);
    h.sql("update provider_recovery_tasks set lease_expires_at=now()-interval '1 second' where lease_id is not null").await;
    recovery::revalidate(&h.hub).await.unwrap();
    let expired = h.next().await;
    assert_eq!(expired.id, t.id);
    assert_eq!(expired.recommended_account_id, t.recommended_account_id);
    let skipped = h.action(&expired, json!({"action":"skip"})).await;
    assert_eq!(skipped.next_actionable_task.unwrap().host, "two");
    h.action(&expired, json!({"action":"prioritize"})).await;
    let t = h.next().await;
    assert_eq!(t.host, "one");
    let deferred = h.action(&t, json!({"action":"snooze","resume_after":Utc::now()+Duration::hours(1)})).await;
    assert_eq!(deferred.task.wait_reason, Some(WaitReason::Snoozed));
    let next = h.start(&deferred.next_actionable_task.unwrap()).await;
    let failed = h.complete(&next, "account_suspended", "e").await.task;
    assert_eq!(failed.failure_code, Some(FailureCode::AccountSuspended));
    assert!(failed.guidance.is_some());
    h.restart().await;
    assert_eq!(h.inspector("e").await["auth_state"], "suspended");
    assert_eq!(h.inspector("b").await["auth_state"], "authenticated");
    assert_eq!(h.post("alice", &path(&failed, "action"), json!({"action":"retry"})).await.status(), 409);
    assert!(h.queue().await.next_actionable_task.is_none());
    h.post("operator", CLEAR, json!({"account_id":"e"})).await.error_for_status().unwrap();
    assert_ne!(h.inspector("e").await["auth_state"], "suspended");
    assert_eq!(h.queue().await.tasks.iter().find(|t| t.id == failed.id).unwrap().actions, ["retry"]);
    assert_eq!(h.action(&failed, json!({"action":"retry"})).await.task.recovery_state, RecoveryState::ActionRequired);
    h.finish().await;
}

#[tokio::test]
async fn native_exhaustion_survives_switch_and_late_presence() {
    let Some(h) = Test::new().await else { return };
    let late = presence("one", "d");
    let mut p = presence("one", "d");
    p["neon_quota"] = quota(0., 0.5);
    h.observe(p).await;
    let t = h.start(&h.next().await).await;
    assert_eq!(t.expected_account.as_deref(), Some("e"));
    let mut native = report(&t, "verified", "e");
    native.as_object_mut().unwrap().remove("lease_id");
    assert_eq!(h.post("alice", &path(&t, "complete"), native.clone()).await.status(), 422);
    native["lease_id"] = json!(t.lease_id);
    native["signed_in_email"] = json!("e@example.test");
    native["matched_expected"] = json!(true);
    assert_eq!(h.call(&t, "complete", native).await.task.recovery_state, RecoveryState::Authenticated);
    h.observe(late).await;
    assert_eq!(h.inspector("d").await["quota_state"], "exhausted");
    assert_eq!(h.inspector("e").await["active_workstations"][0]["host"], "one");
    h.observe(presence("two", "a")).await;
    assert_eq!(h.next().await.recommended_account_id.as_deref(), Some("f"));
    h.finish().await;
}

#[tokio::test]
async fn proxy_filenames_require_an_owner_scoped_native_binding() {
    let Some(h) = Test::new().await else { return };
    const IDENTITIES: &str = "providers/antigravity/recovery/identities";
    h.sql(
        "update model_accounts set source_account_id=id||'.json',host='one',unix_user='alice' where id in ('a','d');
           update model_source_grants set evidence_kinds='[\"account_presence\",\"quota_windows\",\"account_inventory\"]' where host='one'",
    )
    .await;
    let mut observation = presence("one", "primary");
    observation["signed_in_email"] = json!("primary@example.test");
    assert_eq!(h.post("collector", PRESENCE, observation.clone()).await.status(), 422);
    let inventory = json!({"host":"one","unix_user":"alice","accounts":[
        {"id":"a","email":"primary@example.test"},{"id":"d","email":"secondary@example.test"}]});
    assert_eq!(h.post("collector", IDENTITIES, inventory.clone()).await.status(), 403);
    h.sql("update model_source_grants set can_claim_operations=true where host='one'").await;
    for (field, value) in
        [("email", "https://example.test/authorize?code=private"), ("token", "private"), ("email", "ya29.private@example.test")]
    {
        let mut bad = inventory.clone();
        bad["accounts"][1][field] = json!(value);
        let rejected = h.post("collector", IDENTITIES, bad).await;
        assert_eq!(rejected.status(), 422);
        assert!(!rejected.text().await.unwrap().contains("private"));
    }
    let count: usize = h.post("collector", IDENTITIES, inventory).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(count, 2);
    let mut foreign = observation.clone();
    foreign["host"] = json!("private");
    foreign["unix_user"] = json!("bob");
    assert_eq!(h.post("collector", PRESENCE, foreign).await.status(), 422);
    h.observe(observation).await;
    let t = h.start(&h.next().await).await;
    assert_eq!(t.expected_account.as_deref(), Some("secondary@example.test"));
    assert!(!h.get("agent", ACCOUNTS).await.text().await.unwrap().contains("secondary@example.test"));
    let mut verified = report(&t, "verified", "secondary");
    verified["matched_expected"] = json!(true);
    verified["signed_in_email"] = json!("secondary@example.test");
    assert_eq!(h.call(&t, "complete", verified).await.task.recovery_state, RecoveryState::Authenticated);
    h.observe(presence("private", "c")).await;
    let bob: RecoveryQueue = h.get("bob", QUEUE).await.error_for_status().unwrap().json().await.unwrap();
    assert!(bob.tasks.iter().all(|t| t.expected_account.as_deref() != Some("secondary@example.test")));
    h.finish().await;
}

#[tokio::test]
async fn restrictions_conflicts_and_ambiguous_mappings_block_override() {
    let Some(h) = Test::new().await else { return };
    h.sql(
        "update model_accounts set error_kind='permission_denied',error_source='collector',error_message='Restricted',error_at=now() where id='d';
        update model_accounts set error_kind='quota_exhausted',error_source='quota_probe',error_message='Exhausted',error_at=now() where id='e';
        update model_accounts set cooldown_until=now()+interval '10 minutes' where id='f';
        update model_accounts set email='duplicate@example.test' where id in ('g','h');
        update model_accounts set is_active=true where id='i'",
    )
    .await;
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let t = h.next().await;
    assert_eq!(t.recommended_account_id.as_deref(), Some("j"));
    for id in ["d", "e", "f", "g", "h", "i", "k"] {
        assert_eq!(h.post("alice", &path(&t, "action"), json!({"action":"override_account","account_id":id})).await.status(), 409);
    }
    assert_eq!(h.reservations().await, ["j", "k"]);
    h.sql("update model_accounts set error_kind='account_suspended',error_source='collector',error_message='Suspended',error_at=now() where id='j'").await;
    recovery::revalidate(&h.hub).await.unwrap();
    h.sql("update model_accounts set error_kind=null,error_source=null,error_message=null,error_at=null where id='j'").await;
    assert_eq!(h.inspector("j").await["auth_state"], "suspended");
    let q = h.queue().await;
    assert_eq!(q.next_actionable_task.unwrap().host, "two");
    assert_eq!(q.tasks[1].failure_code, Some(FailureCode::AccountSuspended));
    assert_eq!(h.reservations().await, ["k"]);
    h.finish().await;
}

#[tokio::test]
async fn unauthenticated_probe_uses_last_binding_and_different_owners_can_approve_independently() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "d")).await;
    let mut p = presence("one", "d");
    p["signed_in_account"] = Value::Null;
    p["auth_state"] = json!("unauthenticated");
    h.observe(p).await;
    let task = h.next().await;
    assert_eq!(task.trigger, Trigger::CredentialReauth);
    assert_eq!(task.expected_account.as_deref(), Some("d"));
    let t = h.start(&task).await;
    h.observe(presence("private", "a")).await;
    let bob = h.get("bob", QUEUE).await.json::<RecoveryQueue>().await.unwrap().next_actionable_task.unwrap();
    assert_eq!(bob.recommended_account_id.as_deref(), Some("e"));
    assert_eq!(h.post("bob", &path(&bob, "start"), json!({})).await.status(), 200);
    let done = h.complete(&t, "verified", "d").await;
    assert_eq!(done.task.recovery_state, RecoveryState::Authenticated);
    assert!(done.next_actionable_task.is_none());
    assert_eq!(h.reservations().await, ["e"]);
    h.finish().await;
}

#[tokio::test]
async fn original_quota_reset_during_switch_releases_approval_and_reservation() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let lease = h.start(&h.next().await).await;
    assert_eq!(lease.trigger, Trigger::QuotaExhaustedSwitch);
    assert_eq!(h.reservations().await, ["d"]);
    let mut reset = presence("one", "a");
    reset["neon_quota"] = quota(0.7, 0.6);
    h.observe(reset).await;
    assert!(h.queue().await.tasks.is_empty());
    assert!(h.reservations().await.is_empty());
    assert_eq!(h.inspector("a").await["history"][0]["event_type"], "recovered_automatically");
    h.finish().await;
}

#[tokio::test]
async fn same_account_presence_preserves_reauth_until_verified_completion() {
    let Some(mut h) = Test::new().await else { return };
    let mut expired = presence("one", "d");
    expired["auth_state"] = json!("expired");
    h.observe(expired).await;
    let lease = h.start(&h.next().await).await;
    assert_eq!(lease.trigger, Trigger::CredentialReauth);
    h.observe(presence("two", "a")).await;
    h.observe(presence("one", "d")).await;
    h.restart().await;
    let q = h.queue().await;
    assert!(q.next_actionable_task.is_none());
    let active = q.tasks.iter().find(|t| t.id == lease.id).unwrap();
    assert_eq!(active.recovery_state, RecoveryState::AwaitingApproval);
    assert_eq!(active.lease_id, lease.lease_id);
    assert_eq!(active.lease_expires_at, lease.lease_expires_at);
    assert_eq!(active.actual_signed_in_account, None);
    let done = h.complete(&lease, "verified", "d").await;
    assert_eq!(done.task.recovery_state, RecoveryState::Authenticated);
    assert_eq!(done.task.closed_reason.as_deref(), Some("authenticated"));
    assert_eq!(done.task.verified_quota.weekly_remaining_percent, Some(50.));
    assert_eq!(done.next_actionable_task.unwrap().host, "two");
    h.finish().await;
}

#[tokio::test]
async fn reauth_lease_releases_on_unavailability_and_does_not_outlive_expiry() {
    let Some(h) = Test::new().await else { return };
    for (outcome, reason) in [("host_unreachable", WaitReason::OfflineHost), ("keyring_locked", WaitReason::KeyringLocked)] {
        let mut p = presence("one", "d");
        p["auth_state"] = json!("expired");
        h.observe(p).await;
        let lease = h.start(&h.next().await).await;
        let waiting = h.complete(&lease, outcome, "d").await.task;
        assert_eq!(waiting.wait_reason, Some(reason));
        assert!(waiting.lease_id.is_none());
    }
    let mut p = presence("one", "d");
    p["auth_state"] = json!("expired");
    h.observe(p).await;
    let lease = h.start(&h.next().await).await;
    h.observe(presence("one", "d")).await;
    h.sql("update provider_recovery_tasks set lease_expires_at=now()-interval '1 second' where lease_id is not null").await;
    assert!(h.queue().await.tasks.is_empty());
    assert_eq!(h.inspector("d").await["history"][0]["event_type"], "recovered_automatically");
    assert_eq!(h.post("alice", &path(&lease, "complete"), report(&lease, "verified", "d")).await.status(), 404);
    h.finish().await;
}

#[tokio::test]
async fn completion_needs_current_native_proof_and_mismatch_consent_cannot_outlive_it() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    for field in ["matched_expected", "keyring_state", "neon_quota"] {
        let t = h.start(&h.next().await).await;
        let mut incomplete = report(&t, "verified", "d");
        incomplete.as_object_mut().unwrap().remove(field);
        let failed = h.call(&t, "complete", incomplete).await.task;
        assert_eq!(failed.failure_code, Some(FailureCode::VerificationFailed));
        h.action(&failed, json!({"action":"retry"})).await;
    }
    let t = h.start(&h.next().await).await;
    h.sql("update model_accounts set email='different@example.test' where id='e'").await;
    let mut alias = report(&t, "account_mismatch", "e");
    alias["signed_in_email"] = json!("e@stranger.example");
    assert!(!h.call(&t, "complete", alias).await.task.actual_account_conflict_free);
    let accept = json!({"action":"accept_actual_account"});
    assert_eq!(h.post("alice", &path(&t, "action"), accept.clone()).await.status(), 409);
    let t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    assert!(h.complete(&t, "account_mismatch", "g").await.task.actual_account_conflict_free);
    let mut expired = presence("one", "g");
    expired["auth_state"] = json!("expired");
    h.observe(expired).await;
    assert_eq!(h.post("alice", &path(&t, "action"), accept).await.status(), 409);
    h.finish().await;
}

#[tokio::test]
async fn mismatch_needs_eligible_verified_identity_and_explicit_consent() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let accept = json!({"action":"accept_actual_account"});
    let mut t = h.start(&h.next().await).await;
    let mut unknown = report(&t, "account_mismatch", "stranger");
    unknown["signed_in_email"] = json!("stranger@example.test");
    let mismatch = h.call(&t, "complete", unknown).await.task;
    assert_eq!(mismatch.actual_signed_in_account.as_deref(), Some("stranger"));
    assert_eq!(h.post("alice", &path(&t, "action"), accept.clone()).await.status(), 409);
    t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    let mut empty = report(&t, "account_mismatch", "e");
    empty["neon_quota"] = quota(0.5, 0.);
    h.call(&t, "complete", empty).await;
    assert_eq!(h.post("alice", &path(&t, "action"), accept.clone()).await.status(), 409);
    t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    h.observe(presence("two", "g")).await;
    h.complete(&t, "account_mismatch", "g").await;
    assert_eq!(h.post("alice", &path(&t, "action"), accept).await.status(), 409);
    h.observe(presence("one", "g")).await;
    assert_eq!(h.queue().await.tasks[0].failure_code, Some(FailureCode::AccountMismatch));
    let retry = h.action(&t, json!({"action":"retry"})).await.task;
    assert_eq!(retry.recovery_state, RecoveryState::ActionRequired);
    assert_eq!(retry.expected_account.as_deref(), Some("d"));
    let done = h.complete(&h.start(&retry).await, "verified", "d").await;
    assert_eq!(done.task.recovery_state, RecoveryState::Authenticated);
    assert!(h.reservations().await.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn aborted_and_failed_attempts_do_not_wedge_the_browser_slot() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let t = h.start(&h.next().await).await;
    let other = &h.queue().await.tasks[1];
    h.action(other, json!({"action":"prioritize"})).await;
    let cancelled = h.action(&t, json!({"action":"cancel_approval","lease_id":t.lease_id})).await;
    assert_eq!(cancelled.next_actionable_task.unwrap().id, t.id);
    let expired = h.complete(&h.start(&t).await, "approval_expired", "a").await;
    assert_eq!(expired.task.recovery_state, RecoveryState::ActionRequired);
    assert_eq!(expired.task.recommended_account_id, t.recommended_account_id);
    for (outcome, code) in [("transport_failed", FailureCode::TransportFailed), ("verification_failed", FailureCode::VerificationFailed)] {
        let failed = h.complete(&h.start(&t).await, outcome, "a").await;
        assert_eq!(failed.task.failure_code, Some(code));
        assert_eq!(failed.next_actionable_task.unwrap().id, other.id);
        h.action(&t, json!({"action":"retry"})).await;
    }
    for (outcome, reason) in [("host_unreachable", WaitReason::OfflineHost), ("keyring_locked", WaitReason::KeyringLocked)] {
        let waiting = h.complete(&h.start(&t).await, outcome, "a").await;
        assert_eq!(waiting.task.wait_reason, Some(reason));
        assert_eq!(waiting.next_actionable_task.unwrap().id, other.id);
        h.observe(presence("one", "a")).await;
        assert_eq!(h.next().await.id, t.id);
    }
    h.finish().await;
}

#[tokio::test]
async fn verifying_recovers_when_both_windows_are_measured_again() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let id = h.next().await.id;
    h.sql("update model_quota_latest set resets_at=now()-interval '1 second' where account_id='a'").await;
    assert_eq!(h.queue().await.tasks[0].recovery_state, RecoveryState::Verifying);
    assert!(h.reservations().await.is_empty());
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(0.6, 0.3);
    h.observe(p).await;
    assert!(h.queue().await.tasks.is_empty());
    let event = &h.inspector("a").await["history"][0];
    assert_eq!(event["task_id"], id.to_string());
    assert_eq!(event["task"]["closed_reason"], "recovered_automatically");
    h.finish().await;
}

#[tokio::test]
async fn reauth_requires_confirmed_capacity_and_ambiguous_probes_can_recover() {
    let Some(h) = Test::new().await else { return };
    h.sql(
        "update model_quota_latest set stale=true where account_id='d';
        delete from model_quota_latest where account_id='e'",
    )
    .await;
    for (host, id) in [("one", "d"), ("two", "e")] {
        let mut p = presence(host, id);
        p["auth_state"] = json!("expired");
        h.observe(p).await;
    }
    let mut p = presence("three", "f");
    p["auth_state"] = json!("ambiguous");
    h.observe(p).await;
    assert!(h.queue().await.tasks.is_empty());
    h.observe(presence("three", "f")).await;
    assert_eq!(h.inspector("f").await["auth_state"], "authenticated");
    h.finish().await;
}

#[tokio::test]
async fn credential_failure_is_not_inferred_from_empty_quota_or_ambiguous_probes() {
    let Some(h) = Test::new().await else { return };
    for (host, id, state) in
        [("one", "a", "expired"), ("two", "b", "unauthenticated"), ("three", "d", "ambiguous"), ("four", "e", "suspended")]
    {
        let mut p = presence(host, id);
        p["auth_state"] = json!(state);
        h.observe(p).await;
    }
    assert!(h.queue().await.tasks.is_empty());
    let mut p = presence("one", "a");
    p["auth_state"] = json!("expired");
    p["neon_quota"] = quota(0.3, 0.4);
    h.observe(p).await;
    let task = h.next().await;
    assert_eq!(task.trigger, Trigger::CredentialReauth);
    assert_eq!(task.expected_account.as_deref(), Some("a"));
    assert!(h.reservations().await.is_empty());
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(1., 0.);
    p["neon_quota"]["gemini_weekly"]["reset_time"] = Value::Null;
    h.observe(p).await;
    let switch = h.next().await;
    assert_eq!(switch.trigger, Trigger::QuotaExhaustedSwitch);
    assert_eq!(switch.recommended_account_id.as_deref(), Some("f"));
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(1., 1.);
    h.observe(p).await;
    assert!(h.queue().await.tasks.is_empty());
    let mut p = presence("two", "b");
    p["neon_quota"] = quota(0., 0.5);
    p["neon_quota"]["gemini_5h"]["reset_time"] = json!(Utc::now() - Duration::seconds(1));
    h.observe(p).await;
    assert!(h.queue().await.tasks.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn scoped_grants_personal_stream_and_operator_boundaries_reject_secret_fields() {
    let Some(h) = Test::new().await else { return };
    for user in ["ungranted", "operator", "alice", "tray"] {
        assert_eq!(h.post(user, PRESENCE, presence("one", "a")).await.status(), 403);
    }
    assert_eq!(h.post("collector", PRESENCE, presence("elsewhere", "a")).await.status(), 403);
    let rejected = h.post("alice", "me/recovery/tasks/code=private/start", json!({})).await;
    assert_eq!(rejected.status(), 400);
    assert!(!rejected.text().await.unwrap().contains("private"));
    assert_eq!(h.get("alice", "me/recovery/queue?code=not-a-callback").await.status(), 400);
    for account in ["https://example.test/authorize?code=x", "ya29.private", "1//private", "bearer"] {
        let mut p = presence("one", account);
        p["signed_in_email"] = json!(format!("{account}@example.test"));
        assert_eq!(h.post("collector", PRESENCE, p).await.status(), 422);
    }
    for field in ["password", "two_factor_code", "authorization_url", "code", "session_token", "access_token"] {
        let mut p = presence("one", "a");
        p[field] = json!("secret-must-not-be-echoed");
        let r = h.post("collector", PRESENCE, p).await;
        assert_eq!(r.status(), 422);
        assert!(!r.text().await.unwrap().contains("secret-must-not-be-echoed"));
    }
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(0., 0.3);
    p["neon_quota"]["gemini_weekly"]["token"] = json!("secret");
    assert_eq!(h.post("collector", PRESENCE, p).await.status(), 422);
    assert!(h.queue().await.tasks.is_empty());
    h.observe(presence("private", "c")).await;
    h.observe(presence("one", "a")).await;
    let queue = h.queue().await;
    assert_eq!(queue.tasks.len(), 1);
    let t = queue.next_actionable_task.unwrap();
    assert_eq!(t.unix_user, "alice");
    for (op, body) in [("start", json!({})), ("complete", report(&t, "verified", "e")), ("action", json!({"action":"skip"}))] {
        assert_eq!(h.post("tray", &path(&t, op), body.clone()).await.status(), 403);
        assert_eq!(h.post("bob", &path(&t, op), body.clone()).await.status(), 404);
        let mut bad = body;
        bad["oauth_code"] = json!("secret");
        assert_eq!(h.post("alice", &path(&t, op), bad).await.status(), 422);
    }
    let rows = h.get("alice", ACCOUNTS).await.error_for_status().unwrap().json::<Value>().await.unwrap();
    assert_eq!(
        rows,
        json!([{"id":"a", "provider_id":"antigravity", "sign_in_recovery":{
            "auth_state":"authenticated", "quota_state":"exhausted", "recovery_state":"action_required"
        }}])
    );
    for user in ["tray", "collector"] {
        assert_eq!(h.get(user, ACCOUNTS).await.status(), 403);
    }
    for user in ["tray", "alice", "collector"] {
        assert_eq!(h.post(user, CLEAR, json!({"account_id":"a"})).await.status(), 403);
    }
    assert_eq!(h.get("agent", QUEUE).await.status(), 403);
    let tray: RecoveryQueue = h.get("tray", QUEUE).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(tray.tasks, queue.tasks);
    assert_eq!(h.get("operator", "me/recovery/events").await.status(), 403);
    let mut stream =
        h.http.get(format!("{}/me/recovery/events", h.url)).header("Last-Event-ID", "0").bearer_auth("tray").send().await.unwrap();
    assert_eq!(stream.status(), 200);
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(3), stream.chunk()).await.unwrap().unwrap().unwrap();
    let event = std::str::from_utf8(&chunk).unwrap();
    assert!(event.contains(&t.id.to_string()) && !event.contains("private") && !event.contains("bob"));
    drop(stream);
    let events = recovery::subscribe(&h.hub, 0);
    tokio::pin!(events);
    assert_eq!(events.try_next().await.unwrap().unwrap().unix_user.as_deref(), Some("bob"));
    let ack: Decision =
        h.post("tray", &path(&t, "action"), json!({"action":"ack_notification"})).await.error_for_status().unwrap().json().await.unwrap();
    assert!(ack.task.acknowledged_at.is_some());
    h.post("tray", &path(&t, "action"), json!({"action":"snooze","resume_after":Utc::now()+Duration::minutes(15)}))
        .await
        .error_for_status()
        .unwrap();
    assert_eq!(h.queue().await.tasks[0].wait_reason, Some(WaitReason::Snoozed));
    h.finish().await;
}

#[tokio::test]
async fn migration_can_be_reversed_and_reapplied() {
    let Some(h) = Test::new().await else { return };
    MIGRATOR.undo(&h.hub.db, 36).await.unwrap();
    assert_eq!(domain::pending_migrations(&h.hub.db).await.unwrap(), [37]);
    let down = include_str!("../../domain/migrations/0037_provider_recovery.down.sql");
    h.sql(down).await;
    MIGRATOR.run(&h.hub.db).await.unwrap();
    h.observe(presence("one", "a")).await;
    let id = h.next().await.id;
    h.sql(include_str!("../../domain/migrations/0037_provider_recovery.up.sql")).await;
    assert_eq!(h.next().await.id, id);
    assert_eq!(h.reservations().await, ["d"]);
    h.finish().await;
}
