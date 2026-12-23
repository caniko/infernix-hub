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
    let no_worker = settings.no_worker;
    let server = tokio::spawn(async move {
        let router = fleetix_hubd::router(state.clone());
        if no_worker {
            axum::serve(socket, router).await.unwrap();
            return;
        }
        let wake = tokio::sync::watch::Sender::new(());
        let router = router.layer(axum::Extension(wake.clone()));
        tokio::select! {
            result = axum::serve(socket,router).into_future() => result.unwrap(),
            () = fleetix_hubd::providers::run_loop(state.hub,wake) => panic!("provider workers stopped"),
        }
    });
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
        settings.no_worker = true;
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
        sqlx::query_scalar("select account_id from provider_account_reservations where released_at is null order by account_id")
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
    async fn start_unclaimed(&self, t: &RecoveryTask) -> RecoveryTask {
        self.call(t, "start", json!({})).await.task
    }
    async fn start(&self, t: &RecoveryTask) -> RecoveryTask {
        let lease = self.start_unclaimed(t).await;
        self.action(&lease, json!({"action":"claim_login","lease_id":lease.lease_id})).await.task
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

#[tokio::test]
async fn inspection_limits_each_account_and_pages_older_audit_without_repeating_events() {
    let Some(h) = Test::new().await else { return };
    h.sql(
        "insert into provider_recovery_audit_events(provider_id,account_id,actor,event_type)
         values ('antigravity','b','quiet','test');
         insert into provider_recovery_audit_events(provider_id,account_id,actor,event_type)
         select 'antigravity','a',n::text,'test' from generate_series(1,42) as series(n) order by series.n",
    )
    .await;
    let fleet: OperatorRecovery =
        h.get("operator", "providers/antigravity/recovery").await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(fleet.history.len(), 21);
    assert_eq!(fleet.history.last().unwrap().actor, "quiet");
    let detail = "providers/antigravity/accounts/a/recovery";
    let account: OperatorRecovery = h.get("operator", detail).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(account.history.len(), 20);
    assert_eq!(account.history[0].actor, "42");
    assert_eq!(account.history[19].actor, "23");
    let mut before = account.history[19].event.event_id;
    let page = |id| format!("{detail}/history/before/{id}");
    for user in ["alice", "tray", "agent", "collector"] {
        assert_eq!(h.get(user, &page(before)).await.status(), 403);
    }
    assert_eq!(h.get("operator", &format!("{}?code=bad", page(before))).await.status(), 400);
    assert_eq!(h.get("operator", &format!("{detail}/history/before/bad")).await.status(), 400);
    for range in [3..23, 1..3, 0..0] {
        let rows: Vec<RecoveryAudit> = h.get("operator", &page(before)).await.error_for_status().unwrap().json().await.unwrap();
        assert_eq!(rows.iter().map(|r| r.actor.parse::<i32>().unwrap()).collect::<Vec<_>>(), range.rev().collect::<Vec<_>>());
        if let Some(last) = rows.last() {
            before = last.event.event_id;
        }
    }
    h.finish().await;
}

fn path(t: &RecoveryTask, op: &str) -> String {
    format!("me/recovery/tasks/{}/{op}", t.id)
}
fn keep(t: &RecoveryTask) -> Value {
    json!({"action":"accept_actual_account","account_id":t.actual_signed_in_account.as_ref().unwrap(),"verified_at":t.verified_at.unwrap()})
}
fn report(t: &RecoveryTask, outcome: &str, actual: &str) -> Value {
    let (outcome, error) = match outcome {
        "verified" => ("verified", None),
        "approval_cancelled" => ("cancelled", Some(outcome)),
        "approval_expired" => ("failed", Some("approval_timeout")),
        "host_unreachable" => ("failed", Some("offline_host")),
        "transport_failed" => ("failed", Some("bridge_error")),
        other => ("failed", Some(other)),
    };
    json!({"attempt_id":t.lease_id.unwrap_or_default(), "outcome":outcome,"error_code":error,
        "verification":{"host":t.host,"unix_user":t.unix_user,"auth_state":"authenticated",
        "signed_in_account":actual,"neon_quota":quota(0.7,0.5)}})
}
fn quota(short: f64, weekly: f64) -> Value {
    json!({"state":if short == 0. || weekly == 0. {"exhausted"} else {"available"},
        "gemini_5h":{"remaining_fraction":short,"reset_time":Utc::now()+Duration::hours(2)},
        "gemini_weekly":{"remaining_fraction":weekly,"reset_time":Utc::now()+Duration::days(2)}})
}
fn presence(host: &str, account: &str) -> Value {
    json!({"account_mapping":"matched","provider_id":"antigravity","host":host,"unix_user":if host == "private" {"bob"} else {"alice"},
        "observed_at":Utc::now(),"agy_installed":true,"keyring_state":"unlocked","auth_state":"authenticated","signed_in_account":account})
}

#[tokio::test]
async fn same_local_part_on_different_domains_cannot_verify_the_requested_google_account() {
    let Some(h) = Test::new().await else { return };
    h.sql(
        "update model_accounts set email='work@gmail.com' where id='d'; update model_accounts set email='work@protonmail.com' where id='e'",
    )
    .await;
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    assert_eq!(t.expected_account.as_deref(), Some("work"));
    let mut report = report(&t, "account_mismatch", "work-proton");
    report["verification"]["signed_in_display"] = json!("work@protonmail.com");
    let mismatch = h.call(&t, "complete", report).await.task;
    assert_eq!(mismatch.failure_code, Some(FailureCode::AccountMismatch));
    assert_eq!(mismatch.actual_signed_in_account.as_deref(), Some("e"));
    assert!(mismatch.can_accept_actual_account);
    h.action(&mismatch, keep(&mismatch)).await;
    assert_eq!(h.inspector("e").await["active_workstations"][0]["host"], "one");
    h.finish().await;
}

#[tokio::test]
async fn only_one_member_bridge_can_launch_an_attempt_even_across_restart() {
    let Some(mut h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let lease = h.start_unclaimed(&h.next().await).await;
    assert_eq!(h.post("alice", &path(&lease, "complete"), report(&lease, "verified", "d")).await.status(), 409);
    let url = path(&lease, "action");
    let claim = json!({"action":"claim_login","lease_id":lease.lease_id});
    assert_eq!(h.post("tray", &url, claim.clone()).await.status(), 403);
    assert_eq!(h.post("bob", &url, claim.clone()).await.status(), 404);
    let (a, b) = tokio::join!(h.post("alice", &url, claim.clone()), h.post("alice", &url, claim.clone()));
    let mut codes = [a.status().as_u16(), b.status().as_u16()];
    codes.sort();
    assert_eq!(codes, [200, 409]);
    h.restart().await;
    assert_eq!(h.post("alice", &url, claim.clone()).await.status(), 409);
    h.action(&lease, json!({"action":"cancel_approval","lease_id":lease.lease_id})).await;
    let fresh = h.start_unclaimed(&h.next().await).await;
    assert_eq!(h.post("alice", &url, claim).await.status(), 409);
    h.action(&fresh, json!({"action":"claim_login","lease_id":fresh.lease_id})).await;
    assert_eq!(h.complete(&fresh, "verified", "d").await.task.recovery_state, RecoveryState::Authenticated);
    h.finish().await;
}

#[tokio::test]
async fn concurrent_exhaustions_serialize_approval_across_restart_and_handoff() {
    let Some(mut h) = Test::new().await else { return };
    h.sql(
        "update model_quota_latest set resets_at=now()+case account_id when 'g' then interval '10 minutes'
        when 'f' then interval '20 minutes' when 'e' then interval '30 minutes' else interval '3 hours' end
        where window_key='gemini-weekly'",
    )
    .await;
    tokio::join!(h.observe(presence("one", "a")), h.observe(presence("two", "b")), h.observe(presence("three", "c")));
    let queue = h.queue().await;
    assert_eq!(queue.tasks.len(), 3);
    assert_eq!(queue.tasks.iter().map(|t| t.host.as_str()).collect::<BTreeSet<_>>(), BTreeSet::from(["one", "two", "three"]));
    assert_eq!(queue.tasks.iter().map(|t| t.queue_position.unwrap()).collect::<Vec<_>>(), [1, 2, 3]);
    assert!(queue.tasks.iter().all(|t| t.trigger_kind == Trigger::QuotaExhausted
        && t.auth_state == AuthState::Authenticated
        && t.quota_state == QuotaState::Exhausted));
    assert_eq!(queue.tasks.iter().map(|t| t.recommended_account_id.as_deref().unwrap()).collect::<Vec<_>>(), ["g", "f", "e"]);
    assert_eq!(h.reservations().await, ["e", "f", "g"]);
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
    assert_eq!(h.reservations().await, ["e", "f", "g"]);
    assert_eq!(
        h.post("alice", &path(&lease, "complete"), report(&lease, "verified", lease.expected_account.as_ref().unwrap())).await.status(),
        409
    );
    lease = h.action(&lease, json!({"action":"claim_login","lease_id":lease.lease_id})).await.task;
    for i in 0..3 {
        let result = h.complete(&lease, "verified", lease.expected_account.as_ref().unwrap()).await;
        assert_eq!(result.task.recovery_state, RecoveryState::Authenticated);
        assert_eq!(result.task.verified_account.as_ref().unwrap().neon_quota.gemini_5h.unwrap().remaining_fraction, 0.7);
        assert_eq!(result.next_actionable_task_id, queue.tasks.get(i + 1).map(|t| t.id));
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
async fn ranking_uses_reset_then_capacity_then_id_and_protects_coverage() {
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
    assert_eq!(json!(task.reset(Utc::now())), reset);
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
    h.sql("update model_quota_latest set remaining_percent=50 where account_id in ('d','e'); update provider_workstation_presence set last_seen_at=now()-interval '6 minutes'").await;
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
    assert!(mismatch.task.can_accept_actual_account);
    h.restart().await;
    assert_eq!(h.inspector("a").await["active_workstations"][0]["host"], "one");
    assert_eq!(h.inspector("g").await["quota_state"], "available");
    assert_eq!(h.inspector("g").await["active_workstations"], json!([]));
    let done = h.action(&lease, keep(&mismatch.task)).await;
    let quota = done.task.verified_account.unwrap().neon_quota;
    assert_eq!(quota.gemini_weekly.unwrap().remaining_fraction, 0.5);
    assert_eq!(quota.gemini_5h.unwrap().remaining_fraction, 0.7);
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
    assert_eq!(wrong.task.actual_account_conflict_reason, Some(ConflictReason::ReservedElsewhere));
    assert!(!wrong.task.can_accept_actual_account);
    assert!(!wrong.task.actions.iter().any(|a| a == "accept_actual_account"));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&wrong.task)).await.status(), 409);
    assert_eq!(h.reservations().await, ["d", "e"]);
    let retry = h.action(&t, json!({"action":"retry"})).await.task;
    assert_eq!(retry.expected_account.as_deref(), Some("d"));
    let t = h.start(&retry).await;
    let mismatch = h.complete(&t, "account_mismatch", "g").await.task;
    assert!(mismatch.can_accept_actual_account);
    assert!(mismatch.actions.iter().any(|a| a == "accept_actual_account"));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&wrong.task)).await.status(), 409);
    let accepted = h.action(&t, keep(&mismatch)).await;
    assert_eq!(accepted.task.closed_reason.as_deref(), Some("completed"));
    assert_eq!(accepted.task.quota_state, QuotaState::Available);
    assert_eq!(accepted.next_actionable_task.unwrap().host, "two");
    assert_eq!(h.reservations().await, ["e"]);
    assert_eq!(h.inspector("g").await["active_workstations"][0]["host"], "one");
    h.finish().await;
}

#[tokio::test]
async fn pending_mismatch_is_held_without_stealing_prior_claims_and_keep_is_fenced() {
    let Some(mut h) = Test::new().await else { return };
    h.sql("update model_accounts set enabled=false where id > 'e'").await;
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    let mismatch = h.complete(&t, "account_mismatch", "e").await.task;
    h.restart().await;
    h.observe(presence("two", "b")).await;
    let q = h.queue().await;
    let second = q.tasks.iter().find(|t| t.host == "two").unwrap();
    assert_eq!(second.wait_reason, Some(WaitReason::AllAccountsExhausted));
    assert_eq!(h.post("alice", &path(second, "action"), json!({"action":"override_account","account_id":"e"})).await.status(), 409);
    let retry = h.action(&t, json!({"action":"retry"})).await.task;
    let next = h.complete(&h.start(&retry).await, "account_mismatch", "e").await.task;
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&mismatch)).await.status(), 409);
    assert!(next.can_accept_actual_account);
    h.action(&t, keep(&next)).await;
    h.finish().await;
}

#[tokio::test]
async fn failed_verification_retires_exhausted_target_and_fresh_presence_retires_failure() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    for (outcome, target) in [("verified", "d"), ("verification_failed", "e")] {
        let t = h.start(&h.next().await).await;
        assert_eq!(t.expected_account.as_deref(), Some(target));
        let mut receipt = report(&t, outcome, target);
        receipt["verification"]["neon_quota"] = quota(0.5, 0.);
        let failed = h.call(&t, "complete", receipt).await.task;
        assert_eq!(failed.failure_code, Some(FailureCode::VerificationFailed));
        assert_eq!(h.inspector(target).await["quota_state"], "exhausted");
        if target == "d" {
            h.action(&failed, json!({"action":"retry"})).await;
        }
    }
    let mut healed = presence("one", "a");
    healed["neon_quota"] = quota(0.6, 0.3);
    h.observe(healed).await;
    assert!(h.queue().await.tasks.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn unavailable_mismatch_releases_target_and_uncertain_identity_is_disclosed() {
    let Some(h) = Test::new().await else { return };
    h.sql("update model_accounts set enabled=false where id > 'd'").await;
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    h.complete(&t, "account_mismatch", "stranger").await;
    let mut p = presence("one", "a");
    p["reachable"] = json!(false);
    h.observe(p).await;
    let mut unknown = presence("three", "c");
    unknown["signed_in_account"] = Value::Null;
    unknown["account_mapping"] = json!("unmapped");
    h.observe(unknown).await;
    h.observe(presence("two", "b")).await;
    let next = h.next().await;
    assert_eq!(next.host, "two");
    assert_eq!(next.expected_account.as_deref(), Some("d"));
    assert!(next.coverage_gaps.iter().any(|g| g.host == "three" && g.reason == "ambiguous_identity" && g.last_known_account.is_none()));
    h.finish().await;
}

#[tokio::test]
async fn newer_exhaustion_incident_supersedes_old_quota_until_both_windows_refresh() {
    let Some(h) = Test::new().await else { return };
    h.sql("update model_accounts set error_kind='quota_exhausted',error_at=now() where id='e'").await;
    h.observe(presence("one", "e")).await;
    assert_eq!(h.next().await.trigger_kind, Trigger::QuotaExhausted);
    h.sql("update model_quota_latest set observed_at=now() where account_id='e' and window_key='gemini-5h'").await;
    assert_eq!(h.next().await.quota_state, QuotaState::Exhausted);
    h.sql("update model_quota_latest set observed_at=now() where account_id='e' and window_key='gemini-weekly'").await;
    assert!(h.queue().await.tasks.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn replacement_source_cannot_inherit_native_quota() {
    let Some(h) = Test::new().await else { return };
    let mut p = presence("one", "d");
    p["neon_quota"] = quota(0.6, 0.8);
    h.observe(p).await;
    h.observe(presence("one", "a")).await;
    assert_eq!(h.inspector("d").await["quota_state"], "available");
    let batch = json!({"provider_id":"antigravity","provider_label":"Antigravity","provider_family":"antigravity","source_host":"one","source_user":"alice",
        "collected_at":Utc::now(),"evidence_kinds":["account_inventory"],"accounts":[{"provider_id":"antigravity","id":"d","source_account_id":"new-d","display_name":"new-d","enabled":true}]});
    h.post("operator", "providers/antigravity/observations", batch).await.error_for_status().unwrap();
    assert_eq!(h.inspector("d").await["quota_state"], "unknown");
    assert_ne!(h.next().await.recommended_account_id.as_deref(), Some("d"));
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
    h.sql("update provider_recovery_attempts set lease_expires_at=now()-interval '1 second' where finished_at is null").await;
    recovery::revalidate(&h.hub).await.unwrap();
    let expired = h.next().await;
    assert_eq!(expired.id, t.id);
    assert_eq!(expired.recommended_account_id, t.recommended_account_id);
    let outcome: String = sqlx::query_scalar("select outcome from provider_recovery_attempts where attempt_id=$1")
        .bind(new.lease_id)
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(outcome, "expired");
    let skipped = h.action(&expired, json!({"action":"skip"})).await;
    assert_eq!(skipped.next_actionable_task.unwrap().host, "two");
    assert_eq!(skipped.task.recovery_state, RecoveryState::Skipped);
    assert_eq!(h.queue().await.tasks.len(), 1);
    h.observe(presence("one", "a")).await;
    let t = h.queue().await.tasks.into_iter().find(|t| t.host == "one").unwrap();
    h.action(&t, json!({"action":"prioritize"})).await;
    assert_eq!(h.next().await.host, "one");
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
    assert!(h.queue().await.tasks.iter().find(|t| t.id == failed.id).unwrap().actions.iter().any(|a| a == "retry"));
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
    native.as_object_mut().unwrap().remove("attempt_id");
    assert_eq!(h.post("alice", &path(&t, "complete"), native.clone()).await.status(), 422);
    native["attempt_id"] = json!(t.lease_id);
    native["verification"]["signed_in_display"] = json!("e@example.test");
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
    observation["signed_in_display"] = json!("primary@example.test");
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
    assert_eq!(t.expected_account.as_deref(), Some("secondary"));
    assert!(!h.get("agent", ACCOUNTS).await.text().await.unwrap().contains("secondary@example.test"));
    let mut verified = report(&t, "verified", "secondary");
    verified["verification"]["signed_in_display"] = json!("secondary@example.test");
    assert_eq!(h.call(&t, "complete", verified).await.task.recovery_state, RecoveryState::Authenticated);
    h.observe(presence("private", "c")).await;
    let bob: RecoveryQueue = h.get("bob", QUEUE).await.error_for_status().unwrap().json().await.unwrap();
    assert!(bob.tasks.iter().all(|t| t.expected_account.as_deref() != Some("secondary")));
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
    h.action(&t, json!({"action":"override_account","account_id":"j"})).await;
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
    p["account_mapping"] = json!("none");
    p["auth_state"] = json!("unauthenticated");
    h.observe(p).await;
    let task = h.next().await;
    assert_eq!(task.trigger_kind, Trigger::AuthExpired);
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
    assert_eq!(lease.trigger_kind, Trigger::QuotaExhausted);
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
    assert_eq!(lease.trigger_kind, Trigger::AuthExpired);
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
    assert_eq!(done.task.closed_reason.as_deref(), Some("completed"));
    assert_eq!(done.task.verified_account.unwrap().neon_quota.gemini_weekly.unwrap().remaining_fraction, 0.5);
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
    for field in ["signed_in_account", "auth_state", "neon_quota"] {
        let t = h.start(&h.next().await).await;
        let mut incomplete = report(&t, "verified", "d");
        incomplete["verification"][field] = if field == "auth_state" { json!("expired") } else { Value::Null };
        let failed = h.call(&t, "complete", incomplete).await.task;
        assert_eq!(failed.failure_code, Some(FailureCode::VerificationFailed));
        h.action(&failed, json!({"action":"retry"})).await;
    }
    let t = h.start(&h.next().await).await;
    h.sql("update model_accounts set email='different@example.test' where id='e'").await;
    let mut alias = report(&t, "account_mismatch", "e");
    alias["verification"]["signed_in_display"] = json!("e@stranger.example");
    let alias = h.call(&t, "complete", alias).await.task;
    assert!(!alias.can_accept_actual_account);
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&alias)).await.status(), 409);
    let t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    let actual = h.complete(&t, "account_mismatch", "g").await.task;
    assert!(actual.can_accept_actual_account);
    let mut expired = presence("one", "g");
    expired["auth_state"] = json!("expired");
    h.observe(expired).await;
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&actual)).await.status(), 409);
    h.finish().await;
}

#[tokio::test]
async fn mismatch_needs_eligible_verified_identity_and_explicit_consent() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let mut t = h.start(&h.next().await).await;
    let mut unknown = report(&t, "account_mismatch", "stranger");
    unknown["verification"]["signed_in_display"] = json!("stranger@example.test");
    let mismatch = h.call(&t, "complete", unknown).await.task;
    assert_eq!(mismatch.actual_signed_in_account.as_deref(), Some("stranger"));
    assert_eq!(mismatch.actual_account_conflict_reason, Some(ConflictReason::UnknownAccount));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&mismatch)).await.status(), 409);
    t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    let mut empty = report(&t, "account_mismatch", "e");
    empty["verification"]["neon_quota"] = quota(0.5, 0.);
    let empty = h.call(&t, "complete", empty).await.task;
    assert_eq!(empty.actual_account_conflict_reason, Some(ConflictReason::QuotaExhausted));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&empty)).await.status(), 409);
    t = h.start(&h.action(&t, json!({"action":"retry"})).await.task).await;
    h.observe(presence("two", "g")).await;
    let active = h.complete(&t, "account_mismatch", "g").await.task;
    assert_eq!(active.actual_account_conflict_reason, Some(ConflictReason::ActiveElsewhere));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&active)).await.status(), 409);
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
async fn exhausted_or_suspended_credentials_switch_instead_of_reauthenticating() {
    let Some(h) = Test::new().await else { return };
    for (host, id, state) in
        [("one", "a", "expired"), ("two", "b", "unauthenticated"), ("three", "d", "ambiguous"), ("four", "e", "suspended")]
    {
        let mut p = presence(host, id);
        p["auth_state"] = json!(state);
        h.observe(p).await;
    }
    let queue = h.queue().await;
    assert_eq!(
        queue.tasks.iter().map(|t| t.trigger_kind).collect::<Vec<_>>(),
        [Trigger::AuthExpired, Trigger::AuthExpired, Trigger::AccountSuspended]
    );
    assert!(queue.tasks.iter().all(|t| t.recommended_account_id.is_some() && t.expected_account.as_ref() != Some(&t.current_account_id)));
    assert_eq!(h.inspector("e").await["auth_state"], "suspended");
    for (host, id) in [("two", "b"), ("four", "e")] {
        let mut p = presence(host, id);
        p["neon_quota"] = quota(1., 1.);
        if host == "four" {
            h.post("operator", CLEAR, json!({"account_id":"e"})).await.error_for_status().unwrap();
        }
        h.observe(p).await;
    }
    let mut p = presence("one", "a");
    p["auth_state"] = json!("expired");
    p["neon_quota"] = quota(0.3, 0.4);
    h.observe(p).await;
    let task = h.next().await;
    assert_eq!(task.trigger_kind, Trigger::AuthExpired);
    assert_eq!(task.expected_account.as_deref(), Some("a"));
    assert!(h.reservations().await.is_empty());
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(1., 0.);
    p["neon_quota"]["gemini_weekly"]["reset_time"] = Value::Null;
    h.observe(p).await;
    let switch = h.next().await;
    assert_eq!(switch.trigger_kind, Trigger::QuotaExhausted);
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
        p["signed_in_display"] = json!(format!("{account}@example.test"));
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
    assert_eq!(domain::pending_migrations(&h.hub.db).await.unwrap(), [37, 38, 39]);
    let down = include_str!("../../domain/migrations/0037_provider_recovery.down.sql");
    h.sql(down).await;
    MIGRATOR.run(&h.hub.db).await.unwrap();
    h.observe(presence("one", "a")).await;
    let id = h.next().await.id;
    MIGRATOR.undo(&h.hub.db, 37).await.unwrap();
    MIGRATOR.run(&h.hub.db).await.unwrap();
    assert_eq!(h.next().await.id, id);
    assert_eq!(h.reservations().await, ["d"]);
    h.finish().await;
}

#[tokio::test]
async fn ordered_overrides_and_offline_holds_survive_restart_without_disclosing_foreign_bindings() {
    let Some(mut h) = Test::new().await else { return };
    h.sql(
        "update model_accounts set tier_multiplier=2 where id='e';
           update model_quota_latest set remaining_percent=25 where account_id='e';
           update model_quota_latest set observed_at=now()-interval '61 minutes' where account_id='k' and window_key='gemini-weekly';
           update model_accounts set unix_user='bob' where id='j'",
    )
    .await;
    h.observe(presence("four", "d")).await;
    let mut offline = presence("four", "d");
    offline["reachable"] = json!(false);
    offline["signed_in_account"] = Value::Null;
    offline["account_mapping"] = json!("none");
    offline["auth_state"] = json!("unknown");
    h.observe(offline).await;
    h.observe(presence("private", "h")).await;
    let mut p = presence("one", "a");
    p["provider_id"] = json!("agy");
    p["neon_quota"] = quota(-0.1, 0.8);
    p["neon_quota"]["gemini_5h"]["reset_time"] = Value::Null;
    h.post("collector", "providers/agy/presence", p).await.error_for_status().unwrap();
    h.restart().await;
    let t = h.next().await;
    assert_eq!(t.recommended_account_id.as_deref(), Some("e"));
    assert_eq!(t.current_account.as_ref().unwrap().neon_quota.gemini_weekly.unwrap().remaining_fraction, 0.8);
    assert!(t.recommended_account.as_ref().unwrap().neon_quota.gemini_5h.unwrap().reset_time.is_some());
    assert_eq!(t.eligible_overrides.iter().map(|a| a.account_id.as_str()).collect::<Vec<_>>(), ["f", "g", "i"]);
    assert!(t.eligible_overrides.iter().all(|a| a.neon_quota.gemini_5h.is_some() && a.neon_quota.gemini_weekly.is_some()));
    assert!(t.coverage_gaps.iter().any(|g| g.host == "four" && g.last_known_account.as_deref() == Some("d")));
    let text = h.get("alice", QUEUE).await.text().await.unwrap();
    assert!(!text.contains("private") && !text.contains("bob"));
    let full = "providers/antigravity/recovery";
    let detail = "providers/antigravity/accounts/d/recovery";
    for path in [full, detail] {
        for user in ["alice", "agent", "collector"] {
            assert_eq!(h.get(user, path).await.status(), 403);
        }
    }
    let all: Value = h.get("operator", full).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(all["tasks"][0]["queue_position"], 1);
    let alias: Vec<Value> = h.get("operator", "providers/agy/accounts").await.error_for_status().unwrap().json().await.unwrap();
    let current = alias.iter().find(|a| a["id"] == "a").unwrap();
    assert_eq!(current["sign_in_recovery"]["suggested_replacement"], "e");
    assert_eq!(all["history"][0]["actor"], "collector:collector");
    assert_eq!(all["history"][0]["task_id"], t.id.to_string());
    assert!(all["workstations"].as_array().unwrap().iter().any(|s| s["host"] == "private"));
    let held: Value = h.get("operator", detail).await.error_for_status().unwrap().json().await.unwrap();
    let station = &held["workstations"][0];
    assert_eq!(station["last_known_account"], "d");
    assert!(station["current_account"].is_null() && station["last_verified_at"].is_string());
    assert_eq!(station["reachable"], false);
    assert_eq!(held["accounts"].as_array().unwrap().len(), 1);
    assert_eq!(held["accounts"][0]["last_verified_at"], station["last_verified_at"]);
    h.finish().await;
}

#[tokio::test]
async fn snoozing_an_exhausted_pool_preserves_the_reset_deadline_without_claiming_new_capacity() {
    let Some(h) = Test::new().await else { return };
    h.sql("update model_quota_latest set remaining_percent=0 where provider_id='antigravity' and window_key='gemini-weekly'").await;
    h.observe(presence("one", "a")).await;
    let q = h.queue().await;
    let task = &q.tasks[0];
    let muted = h.action(task, json!({"action":"snooze","preset":"15m"})).await.task;
    assert_eq!(muted.wait_reason, Some(WaitReason::AllAccountsExhausted));
    assert_eq!(muted.resume_after, task.resume_after);
    assert!(muted.snooze_until.unwrap() < task.resume_after.unwrap());
    h.sql("update model_quota_latest set remaining_percent=50 where account_id='d'").await;
    let q = h.queue().await;
    assert_eq!(q.tasks[0].wait_reason, Some(WaitReason::Snoozed));
    assert!(q.next_actionable_task_id.is_none());
    assert!(h.reservations().await.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn fresh_identity_clears_an_ambiguous_probe_and_recovery_during_approval_wins_on_cancellation() {
    let Some(h) = Test::new().await else { return };
    let mut ambiguous = presence("one", "a");
    ambiguous["auth_state"] = json!("ambiguous");
    h.observe(ambiguous).await;
    assert!(h.queue().await.next_actionable_task_id.is_none());
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    let mut recovered = presence("one", "a");
    recovered["neon_quota"] = quota(0.9, 0.7);
    h.observe(recovered).await;
    let late = h.post("alice", &path(&t, "action"), json!({"action":"cancel_approval","lease_id":t.lease_id})).await;
    assert_eq!(late.status(), 404);
    assert!(h.queue().await.tasks.is_empty());
    assert_eq!(h.inspector("a").await["history"][0]["event_type"], "recovered_automatically");
    assert!(h.reservations().await.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn snooze_presets_survive_reconnect_and_recheck_before_prompting() {
    let Some(mut h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let q = h.queue().await;
    for (task, preset, minutes) in [(&q.tasks[1], "15m", 15), (&q.tasks[0], "1h", 60)] {
        let before = Utc::now();
        let snoozed = h.action(task, json!({"action":"snooze","preset":preset})).await.task;
        let deadline = snoozed.snooze_until.unwrap();
        assert!(deadline >= before + Duration::minutes(minutes) && deadline <= Utc::now() + Duration::minutes(minutes));
        assert!(snoozed.queue_position.is_none());
    }
    assert!(h.reservations().await.is_empty());
    let mut locked = presence("one", "a");
    locked["keyring_state"] = json!("locked");
    h.observe(locked).await;
    let muted = h.action(&q.tasks[0], json!({"action":"snooze","preset":"tomorrow"})).await.task;
    assert_eq!(muted.wait_reason, Some(WaitReason::KeyringLocked));
    let tomorrow = chrono::Local::now()
        .date_naive()
        .succ_opt()
        .unwrap()
        .and_hms_opt(9, 0, 0)
        .unwrap()
        .and_local_timezone(chrono::Local)
        .earliest()
        .unwrap()
        .to_utc();
    assert_eq!(muted.snooze_until, Some(tomorrow));
    h.observe(presence("one", "a")).await;
    h.restart().await;
    let q = h.queue().await;
    assert!(q.next_actionable_task_id.is_none());
    assert_eq!(q.tasks[0].snooze_until, Some(tomorrow));
    let reset = q.tasks[0].current_account.as_ref().unwrap().neon_quota.gemini_5h.unwrap().reset_time;
    let until = h.action(&q.tasks[0], json!({"action":"snooze","preset":"until_reset"})).await.task;
    assert_eq!(until.snooze_until, reset);
    let mut p = presence("one", "a");
    p["neon_quota"] = quota(0.9, 0.7);
    h.observe(p).await;
    assert_eq!(h.inspector("a").await["history"][0]["task"]["recovery_state"], "recovered_automatically");
    let mut offline = presence("two", "b");
    offline["reachable"] = json!(false);
    h.observe(offline).await;
    h.sql("update provider_recovery_tasks set snooze_until=now() where host='two'; update model_accounts set enabled=false where id='d'")
        .await;
    let q = h.queue().await;
    assert_eq!(q.tasks.len(), 1);
    assert_eq!(q.tasks[0].wait_reason, Some(WaitReason::OfflineHost));
    assert!(q.tasks[0].snooze_until.is_none());
    h.observe(presence("two", "b")).await;
    let ready = h.next().await;
    assert_eq!(ready.expected_account.as_deref(), Some("e"));
    let lease = h.start(&ready).await;
    let failed = h.complete(&lease, "transport_failed", "b").await.task;
    let muted = h.action(&failed, json!({"action":"snooze","preset":"15m"})).await.task;
    assert!(muted.snooze_until.is_some());
    assert!(h.queue().await.next_actionable_task_id.is_none());
    h.sql("update provider_recovery_tasks set snooze_until=now() where host='two'").await;
    assert_eq!(h.next().await.id, failed.id);
    h.finish().await;
}

#[tokio::test]
async fn mismatch_consent_rechecks_live_inventory_and_offline_holds() {
    let Some(mut h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    let actual = h.complete(&t, "verified", "h").await.task;
    assert!(actual.can_accept_actual_account);
    h.restart().await;
    for (sql, reason) in [
        ("update model_accounts set enabled=false where id='h'", ConflictReason::Disabled),
        (
            "update model_accounts set enabled=true where id='h'; update model_quota_latest set stale=true,observed_at=now() where account_id='h'",
            ConflictReason::QuotaStale,
        ),
        (
            "update model_quota_latest set stale=false, remaining_percent=0,observed_at=now() where account_id='h'",
            ConflictReason::QuotaExhausted,
        ),
    ] {
        h.sql(sql).await;
        assert_eq!(h.queue().await.tasks[0].actual_account_conflict_reason, Some(reason));
        assert_eq!(h.post("alice", &path(&t, "action"), keep(&actual)).await.status(), 409);
    }
    h.sql("update model_quota_latest set remaining_percent=50 where account_id='h'").await;
    let mut p = presence("private", "h");
    p["reachable"] = json!(false);
    h.observe(p).await;
    let q = h.queue().await;
    assert_eq!(q.tasks[0].actual_account_conflict_reason, Some(ConflictReason::HeldOfflineElsewhere));
    assert!(!q.tasks[0].can_accept_actual_account);
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&actual)).await.status(), 409);
    let mut p = presence("private", "h");
    p["auth_state"] = json!("suspended");
    h.observe(p).await;
    assert_eq!(h.queue().await.tasks[0].actual_account_conflict_reason, Some(ConflictReason::Suspended));
    assert_eq!(h.post("alice", &path(&t, "action"), keep(&actual)).await.status(), 409);
    h.finish().await;
}

#[tokio::test]
async fn expiry_reselects_invalid_claim_and_committed_auto_resolution_replays_to_sink() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let t = h.start(&h.next().await).await;
    h.sql(
        "update provider_recovery_attempts set lease_expires_at=now();
           update model_accounts set enabled=false where id='d'",
    )
    .await;
    recovery::revalidate(&h.hub).await.unwrap();
    let ready = h.next().await;
    assert_eq!(ready.expected_account.as_deref(), Some("e"));
    assert_eq!(h.post("alice", &path(&t, "complete"), report(&t, "verified", "d")).await.status(), 409);
    let mut reset = presence("one", "a");
    reset["neon_quota"] = quota(1., 1.);
    h.observe(reset).await;
    assert!(h.reservations().await.is_empty());
    let (sink, mut events) = tokio::sync::broadcast::channel(16);
    let hub = h.hub.clone();
    let pump = tokio::spawn(async move { recovery::dispatch(&hub, 0, &sink).await });
    let resolved = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let recovery::RecoveryEvent::TaskAutoResolved(event) = events.recv().await.unwrap() {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(resolved.task_id, Some(t.id));
    assert_eq!(resolved.task.unwrap().recovery_state, RecoveryState::RecoveredAutomatically);
    pump.abort();
    h.finish().await;
}

#[tokio::test]
async fn reauth_and_switch_both_require_fresh_positive_quota_proof() {
    let Some(h) = Test::new().await else { return };
    h.sql("delete from model_quota_latest where account_id='f'").await;
    let mut p = presence("one", "f");
    p["auth_state"] = json!("expired");
    h.observe(p).await;
    let unclaimed = h.start_unclaimed(&h.next().await).await;
    assert_eq!(h.post("alice", &path(&unclaimed, "complete"), report(&unclaimed, "verified", "f")).await.status(), 409);
    let t = h.action(&unclaimed, json!({"action":"claim_login","lease_id":unclaimed.lease_id})).await.task;
    h.observe(presence("one", "f")).await;
    let mut proof = report(&t, "verified", "f");
    proof["verification"]["neon_quota"] = Value::Null;
    let failed = h.call(&t, "complete", proof).await.task;
    assert_eq!(failed.failure_code, Some(FailureCode::VerificationFailed));
    let verifying = h.action(&failed, json!({"action":"retry"})).await.task;
    assert_eq!(verifying.recovery_state, RecoveryState::Verifying);
    let mut fresh_f = presence("one", "f");
    fresh_f["neon_quota"] = quota(0.7, 0.5);
    h.observe(fresh_f).await;
    assert!(h.queue().await.tasks.is_empty());
    h.sql("delete from model_quota_latest where account_id='g'").await;
    let mut g = presence("three", "g");
    g["auth_state"] = json!("expired");
    h.observe(g).await;
    let tg = h.start(&h.next().await).await;
    let mut proof_g = report(&tg, "verified", "g");
    proof_g["verification"]["neon_quota"] = Value::Null;
    let failed_g = h.call(&tg, "complete", proof_g).await.task;
    assert_eq!(failed_g.failure_code, Some(FailureCode::VerificationFailed));
    let retry_g = h.action(&failed_g, json!({"action":"retry"})).await.task;
    let tg2 = h.start(&retry_g).await;
    let success = h.complete(&tg2, "verified", "g").await.task;
    assert_eq!(success.recovery_state, RecoveryState::Authenticated);
    assert_eq!(success.quota_state, QuotaState::Available);
    h.observe(presence("two", "a")).await;
    let t = h.start(&h.next().await).await;
    let mut missing = report(&t, "verified", "d");
    missing["verification"]["neon_quota"] = Value::Null;
    assert_eq!(h.call(&t, "complete", missing).await.task.failure_code, Some(FailureCode::VerificationFailed));
    h.finish().await;
}

#[tokio::test]
async fn observed_mismatch_blocks_launch_on_another_workstation_without_stealing_reservation() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    h.observe(presence("two", "b")).await;
    let pc1 = h.start(&h.next().await).await;
    let wrong = h.complete(&pc1, "verified", "e").await.task;
    assert_eq!(wrong.failure_code, Some(FailureCode::AccountMismatch));
    assert_eq!(wrong.actual_signed_in_account.as_deref(), Some("e"));
    assert!(!wrong.can_accept_actual_account);
    assert_eq!(h.reservations().await, ["d", "e"]);
    let pc2 = h.queue().await.tasks.into_iter().find(|t| t.host == "two").unwrap();
    assert_eq!(pc2.recommended_account_id.as_deref(), Some("e"));
    assert!(!pc2.actions.iter().any(|a| a == "start"));
    assert_eq!(h.post("alice", &path(&pc2, "start"), json!({})).await.status(), 409);
    h.finish().await;
}

#[tokio::test]
async fn late_presence_cannot_erase_newer_failed_verification_exhaustion() {
    let Some(h) = Test::new().await else { return };
    let mut t0 = presence("one", "a");
    t0["observed_at"] = json!(Utc::now() - Duration::seconds(30));
    h.observe(t0).await;
    let lease = h.start(&h.next().await).await;
    let mut receipt = report(&lease, "verification_failed", "d");
    receipt["verification"]["neon_quota"] = quota(0.5, 0.);
    let failed = h.call(&lease, "complete", receipt).await.task;
    assert_eq!(failed.failure_code, Some(FailureCode::VerificationFailed));
    assert_eq!(h.inspector("d").await["quota_state"], "exhausted");
    let mut delayed = presence("one", "d");
    delayed["observed_at"] = json!(Utc::now() - Duration::seconds(10));
    delayed["neon_quota"] = quota(0.8, 0.8);
    h.observe(delayed).await;
    assert_eq!(h.inspector("d").await["quota_state"], "exhausted");
    h.finish().await;
}

#[tokio::test]
async fn identity_replacement_invalidates_stale_keep_and_active_lease() {
    let Some(h) = Test::new().await else { return };
    const IDENTITIES: &str = "providers/antigravity/recovery/identities";
    h.sql(
        "update model_accounts set host='one',unix_user='alice' where id in ('d','g');
         update model_source_grants set can_claim_operations=true,
           evidence_kinds='[\"account_presence\",\"quota_windows\",\"account_inventory\"]' where host='one'",
    )
    .await;
    h.observe(presence("one", "a")).await;
    let lease = h.start(&h.next().await).await;
    let mismatch = h.complete(&lease, "account_mismatch", "g").await.task;
    assert!(mismatch.can_accept_actual_account);
    let remap = json!({"host":"one","unix_user":"alice","accounts":[{"id":"g","email":"g-replaced@gmail.com"}]});
    h.post("collector", IDENTITIES, remap).await.error_for_status().unwrap();
    assert_eq!(h.post("alice", &path(&mismatch, "action"), keep(&mismatch)).await.status(), 409);
    let retry = h.action(&mismatch, json!({"action":"retry"})).await.task;
    let active = h.start(&retry).await;
    assert_eq!(active.expected_account.as_deref(), Some("d"));
    let remap_d = json!({"host":"one","unix_user":"alice","accounts":[{"id":"d","email":"d-replaced@gmail.com"}]});
    h.post("collector", IDENTITIES, remap_d).await.error_for_status().unwrap();
    let after = h.queue().await.tasks.into_iter().find(|t| t.id == active.id).unwrap();
    assert_eq!(after.recovery_state, RecoveryState::ActionRequired);
    assert!(after.lease_id.is_none());
    assert_eq!(after.expected_account.as_deref(), Some("d-replaced"));
    h.finish().await;
}

#[tokio::test]
async fn healed_mismatch_releases_reservations_and_closes_automatically() {
    let Some(h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let lease = h.start(&h.next().await).await;
    let mismatch = h.complete(&lease, "account_mismatch", "e").await.task;
    assert_eq!(mismatch.failure_code, Some(FailureCode::AccountMismatch));
    assert_eq!(h.reservations().await, ["d"]);
    let mut healed = presence("one", "a");
    healed["observed_at"] = json!(Utc::now() + Duration::seconds(2));
    healed["neon_quota"] = quota(0.8, 0.6);
    h.observe(healed).await;
    assert!(h.queue().await.tasks.is_empty());
    assert!(h.reservations().await.is_empty());
    h.finish().await;
}

#[tokio::test]
async fn restart_wakes_persisted_snooze_without_a_queue_read() {
    let Some(mut h) = Test::new().await else { return };
    h.observe(presence("one", "a")).await;
    let task = h.next().await;
    h.action(&task, json!({"action":"snooze","preset":"15m"})).await;
    h.sql("update provider_recovery_tasks set snooze_until=now()+interval '2 seconds'").await;
    h.settings.no_worker = false;
    h.restart().await;
    let mut stream = h.get("tray", "me/recovery/events").await.error_for_status().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut data = Vec::new();
        while let Some(chunk) = stream.chunk().await.unwrap() {
            data.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&data).contains("\"recovery_state\":\"action_required\"") {
                return;
            }
        }
        panic!("tray disconnected");
    })
    .await
    .unwrap();
    assert_eq!(h.reservations().await, ["d"]);
    drop(stream);
    h.finish().await;
}
