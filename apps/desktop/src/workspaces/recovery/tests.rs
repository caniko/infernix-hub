use std::{
    any::Any,
    rc::Rc,
    sync::{Arc, Mutex},
};

use chrono::Utc;
use dioxus::core::{ElementId, Mutation};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixListener},
    sync::broadcast,
    time::timeout,
};

use super::*;
use crate::{
    Workspace, api,
    state::Loaded,
    workspaces::{notifications::NotificationsView, today::TodayView},
};

pub(super) fn row(host: &str, state: RecoveryState, position: i32) -> Value {
    json!({
        "id":Uuid::new_v4(), "provider_id":"antigravity", "unix_user":"alice", "host":host,
        "current_account_id":"main", "recommended_account_id":"secondary", "expected_account":"secondary",
        "recovery_state":state, "auth_state":"authenticated", "quota_state":"exhausted",
        "trigger_kind":"quota_exhausted", "queued_at":Utc::now(), "queue_position":position,
        "actions":["start","snooze","skip","override_account","prioritize","retry","accept_actual_account","cancel_approval"],
        "eligible_overrides":[account("alternate",0.64,0.83),account("another",0.3,0.2)],
        "current_account":{"account_id":"main","quota_state":"exhausted","neon_quota":{"state":"exhausted","gemini_5h":{"remaining_fraction":0.,"reset_time":"2099-01-03T00:00:00Z"}}},
        "recommended_account":account("secondary",0.52,0.75),
        "coverage_gaps":[{"host":"spare", "unix_user":"alice", "last_known_account":"backup", "reason":"offline_host"},
            {"host":"unchecked","unix_user":"alice","reason":"stale_presence"}]
    })
}

fn account(id: &str, short: f64, weekly: f64) -> Value {
    json!({"account_id":id,"quota_state":"available","neon_quota":{"state":"available",
        "gemini_5h":{"remaining_fraction":short,"reset_time":"2099-01-02T00:00:00Z"},
        "gemini_weekly":{"remaining_fraction":weekly,"reset_time":if id=="alternate" {"2099-01-06T00:00:00Z"}else{"2099-01-04T00:00:00Z"}}}})
}

fn render(value: Value) -> String {
    fn root(item: RecoveryTask) -> Element {
        rsx! { TaskRow { item, mask: false, disabled: false, notifications: false, chained: false, send: |_| {} } }
    }
    let mut dom = VirtualDom::new_with_props(root, serde_json::from_value::<RecoveryTask>(value).unwrap());
    text(&dom.rebuild_to_vec().edits)
}

fn text(edits: &[Mutation]) -> String {
    edits
        .iter()
        .filter_map(|m| match m {
            Mutation::CreateText { value } | Mutation::SetText { value } => Some(value.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn states_explain_next_steps_without_exposing_provider_errors() {
    for (state, required, absent) in [
        (Healthy, &["Healthy", "Signed in, quota available"][..], "Retry"),
        (Queued, &["#2", "alice@pc", "Prioritize", "Skip"], "Continue with Google"),
        (
            ActionRequired,
            &[
                "Quota exhausted on main",
                "Recommended replacement: secondary",
                "Auth: Authenticated",
                "Quota: Exhausted",
                "Recovery: Action required",
                "gemini-5h",
                "52% remaining",
                "2099-01-02",
                "gemini-weekly",
                "75% remaining",
                "2099-01-04",
                "Change account",
                "spare",
                "backup is held out of recommendations",
                "unchecked",
                "coverage not fully verified",
                "Continue with Google",
                "Skip",
                "Snooze",
            ],
            "Prioritize",
        ),
        (AwaitingApproval, &["Complete Google sign-in in your browser for secondary on alice@pc", "Cancel"], "Skip"),
        (Verifying, &["Verifying signed-in Google account and Neon quota..."], "Cancel"),
        (Authenticated, &["Authenticated", "Signed in as secondary"], "Retry"),
        (Waiting, &["Waiting", "Retry", "Snooze"], "Skip"),
        (Failed, &["Failed", "Couldn't verify", "Retry", "Change account"], "Continue with Google"),
    ] {
        let mut value = row("pc", state, 2);
        value["guidance"] = json!("untrusted provider response");
        if state == AwaitingApproval {
            value["lease_id"] = json!(Uuid::new_v4());
        }
        let rendered = render(value);
        for word in required {
            assert!(rendered.contains(word), "missing {word}: {rendered}");
        }
        assert!(!rendered.contains(absent) && !rendered.contains("untrusted"), "{rendered}");
    }
    let mut reauth = row("pc", ActionRequired, 1);
    reauth["trigger_kind"] = json!("auth_expired");
    reauth["expected_account"] = json!("main");
    assert!(render(reauth).contains("Session expired on main"));
    for (failure, message) in [("approval_expired", "Approval timed out"), ("transport_failed", "Sign-in bridge unavailable")] {
        let mut v = row("pc", Failed, 1);
        v["failure_code"] = json!(failure);
        let text = render(v);
        assert!(text.contains(message) && text.contains("Retry") && text.contains("Change account"));
    }
    for (reason, phrase) in [
        ("keyring_locked", "Desktop keyring locked"),
        ("offline_host", "PC offline"),
        ("all_accounts_exhausted", "All eligible accounts exhausted — earliest reset at 2099-01-04"),
        ("snoozed", "Snoozed until 2099-01-04"),
    ] {
        let mut value = row("pc", Waiting, 1);
        value["wait_reason"] = json!(reason);
        value["resume_after"] = json!("2099-01-04T00:00:00Z");
        assert!(render(value).contains(phrase));
    }
}

#[test]
fn mismatch_requires_positive_clearance_and_suspension_excludes_retry() {
    let mut value = row("pc", Failed, 1);
    value["failure_code"] = json!("account_mismatch");
    value["actual_signed_in_account"] = json!("wrong");
    let conflict = render(value.clone());
    assert!(conflict.contains("Signed into wrong, expected secondary.") && conflict.contains("Retry as secondary"));
    assert!(!conflict.contains("Keep wrong"));
    value["can_accept_actual_account"] = json!(true);
    value["verified_at"] = json!(Utc::now());
    value["actual_quota_valid_until"] = json!(Utc::now() + chrono::Duration::minutes(5));
    assert!(render(value.clone()).contains("Keep wrong"));
    value["can_accept_actual_account"] = json!(false);
    value["actual_account_conflict_reason"] = json!("reserved_elsewhere");
    let blocked = render(value.clone());
    assert!(blocked.contains("reserved elsewhere") && !blocked.contains("Keep wrong"));
    value["can_accept_actual_account"] = json!(true);
    assert!(render(value.clone()).contains("Keep wrong"));
    value["actual_quota_valid_until"] = json!("2001-01-01T00:00:00Z");
    assert!(!render(value.clone()).contains("Keep wrong"));
    value["failure_code"] = json!("account_suspended");
    let blocked = render(value);
    assert!(blocked.contains("Excluded") && blocked.contains("Google or Antigravity") && !blocked.contains("Retry"));
}

// A real member HTTP connection and a private Unix listener exercise both
// boundaries, including the absence of requests on mount/re-mount.
struct Fixture {
    client: Arc<Personal>,
    socket: UnixListener,
    requests: Arc<Mutex<Vec<String>>>,
    queue: Arc<Mutex<Vec<Value>>>,
    events: broadcast::Sender<Value>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.client.socket.as_ref().unwrap());
        if let Some(path) = &self.client.bridge_token_file {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Fixture {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let path = std::env::temp_dir().join(format!("{}.sock", Uuid::new_v4()));
        let socket = UnixListener::bind(&path).unwrap();
        let bridge_token_file = Some(path.with_extension("token"));
        if let Some(path) = &bridge_token_file {
            std::fs::write(path, "bridge-only").unwrap();
        }
        let client = Arc::new(Personal {
            hub: HubClient::new(&base, "member"),
            token: "member".into(),
            origin: base,
            socket: Some(path),
            bridge_token_file,
        });
        let queue = Arc::new(Mutex::new(vec![row("one", ActionRequired, 1), row("two", Queued, 2), row("three", Queued, 3)]));
        let requests = Arc::new(Mutex::new(vec![]));
        let events = broadcast::channel(10).0;
        let fixture = Self { client, socket, requests: requests.clone(), queue: queue.clone(), events: events.clone() };
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let queue = Arc::clone(&queue);
                let requests = Arc::clone(&requests);
                let events = events.clone();
                tokio::spawn(async move {
                    let mut input = Vec::new();
                    let mut buf = [0; 2048];
                    let (head, body) = loop {
                        let n = stream.read(&mut buf).await.unwrap();
                        if n == 0 {
                            break (String::new(), Value::Null);
                        }
                        input.extend_from_slice(&buf[..n]);
                        let raw = std::str::from_utf8(&input).unwrap();
                        if let Some((head, body)) = raw.split_once("\r\n\r\n") {
                            if head.starts_with("GET") {
                                break (head.to_string(), Value::Null);
                            }
                            if let Ok(value) = serde_json::from_str(body) {
                                break (head.to_string(), value);
                            }
                        }
                    };
                    if head.is_empty() {
                        return;
                    }
                    let path = head.split_whitespace().nth(1).unwrap();
                    requests.lock().unwrap().push(path.into());
                    if path == "/v1/renewals" {
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]").await;
                        return;
                    }
                    if path.starts_with("/v1/providers/") {
                        let _ = stream.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                        return;
                    }
                    assert!(head.contains("authorization: Bearer member") && path.starts_with("/v1/me/recovery/"));
                    if path.ends_with("/events") {
                        let mut rx = events.subscribe();
                        if stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n").await.is_err() {
                            return;
                        }
                        while let Ok(data) = rx.recv().await {
                            if stream.write_all(format!("data: {data}\n\n").as_bytes()).await.is_err() {
                                break;
                            }
                        }
                        return;
                    }
                    let response = {
                        let mut q = queue.lock().unwrap();
                        if path.ends_with("/queue") {
                            json!({"tasks":*q})
                        } else if path.ends_with("/complete") {
                            panic!("the bridge alone owns completion");
                        } else {
                            let task = &mut q[0];
                            assert!(path.contains(task["id"].as_str().unwrap()));
                            if path.ends_with("/start") {
                                assert_eq!(body, json!({}));
                                task["recovery_state"] = json!("awaiting_approval");
                                task["lease_id"] = json!(Uuid::new_v4());
                                task["lease_expires_at"] = json!(Utc::now() + chrono::TimeDelta::minutes(5));
                            } else if body["action"] == "ack_notification" {
                                task["acknowledged_at"] = json!(Utc::now());
                            } else if body["action"] == "cancel_approval" {
                                assert_eq!(body["lease_id"], task["lease_id"]);
                                task["recovery_state"] = json!("action_required");
                                task["lease_id"] = Value::Null;
                            } else if body["action"] == "snooze" {
                                task["recovery_state"] = json!("waiting");
                                task["wait_reason"] = json!("snoozed");
                                task["resume_after"] = body["resume_after"].clone();
                            } else {
                                assert_eq!(body["action"], "override_account");
                                task["recommended_account_id"] = body["account_id"].clone();
                                task["expected_account"] = body["account_id"].clone();
                            }
                            json!({"task": task, "next_actionable_task":null})
                        }
                    }
                    .to_string();
                    let _ = stream
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len())
                                .as_bytes(),
                        )
                        .await;
                });
            }
        });
        fixture
    }

    fn mount(&self, app: fn() -> Element) -> Screen {
        let mut dom = VirtualDom::new(app).with_root_context(self.client.clone()).with_root_context(self.client.hub.clone());
        dom.rebuild_in_place();
        Screen { dom, templates: Default::default() }
    }

    fn starts(&self) -> usize {
        self.requests.lock().unwrap().iter().filter(|p| p.ends_with("/start")).count()
    }
}

struct Screen {
    dom: VirtualDom,
    templates: std::collections::HashMap<ElementId, String>,
}

#[derive(Default)]
struct Paint {
    text: String,
    buttons: Vec<(String, ElementId)>,
}

// Dioxus builds a button prototype once, then clones it with a new mounted
// listener ID on each subsequent step (including after cancel).
async fn until(screen: &mut Screen, phrase: &str) -> Paint {
    let mut paint = Paint::default();
    let result = timeout(Duration::from_secs(3), async {
        loop {
            let batch = screen.dom.render_immediate_to_vec().edits;
            paint.text.push_str(&text(&batch));
            for window in batch.windows(3) {
                match window {
                    [Mutation::CreateText { value }, Mutation::AppendChildren { m: 1 }, Mutation::SetId { id }] => {
                        screen.templates.insert(*id, value.clone());
                    }
                    [Mutation::PushId { id: template }, Mutation::Clone, Mutation::SetId { id }] => {
                        if let Some(value) = screen.templates.get(template) {
                            paint.buttons.push((value.clone(), *id));
                        }
                    }
                    [Mutation::PushId { id }, Mutation::CreateText { value }, Mutation::SetId { .. }] => {
                        paint.buttons.push((value.clone(), *id));
                    }
                    _ => {}
                }
            }
            if paint.text.contains(phrase) || paint.buttons.iter().any(|(label, _)| label == phrase) {
                break;
            }
            screen.dom.wait_for_work().await;
        }
    })
    .await;
    assert!(result.is_ok(), "missing {phrase}: {}", paint.text);
    paint
}

fn click(screen: &mut Screen, edits: &Paint, caption: &str) {
    set_event_converter(Box::new(dioxus::html::SerializedHtmlEventConverter));
    let target = edits.buttons.iter().find(|(label, _)| label == caption).unwrap().1;
    let data = Rc::new(PlatformEventData::new(Box::<SerializedMouseData>::default())) as Rc<dyn Any>;
    screen.dom.runtime().handle_event("click", Event::new(data, true), target);
}

fn member(workspace: Workspace) -> Element {
    fn signal<T: Default + 'static>() -> Signal<T> {
        Signal::new(T::default())
    }
    use_context_provider(|| Store {
        workspace: Signal::new(workspace),
        status: Signal::new(Loaded::ready(api::test_status(Role::Member, None))),
        fleet: signal(),
        notifications: signal(),
        renewals: signal(),
        today: signal(),
        news: signal(),
        personas: signal(),
        projects: signal(),
        workflows: signal(),
        accounts: signal(),
        content: signal(),
        intents: signal(),
        relationships: signal(),
        assets: signal(),
        content_detail: signal(),
        relationship_detail: signal(),
        canon: signal(),
        chat_content: signal(),
        chat_persona: signal(),
        selected_content: signal(),
        selected_news: signal(),
        selected_signal: signal(),
        selected_persona: signal(),
        selected_project: signal(),
        projects_show_individual: signal(),
        selected_relationship: signal(),
        selected_host: signal(),
        focus_proposal: signal(),
        asset_images: signal(),
        release_states: signal(),
        release_content: signal(),
        release_indexed: signal(),
        notice: signal(),
        inspector_open: signal(),
        nav_open: signal(),
        palette_open: signal(),
        poll_busy: signal(),
    });
    if workspace == Workspace::Today {
        rsx! { TodayView {} }
    } else {
        rsx! { NotificationsView {} }
    }
}

pub(in crate::workspaces) async fn lazy(app: fn() -> Element) {
    let fixture = Fixture::new().await;
    let mut dom = fixture.mount(app);
    let edits = until(&mut dom, "Continue with Google").await;
    assert!(edits.text.contains("alice@one"));
    assert_eq!(fixture.starts(), 0);
    assert!(timeout(Duration::from_millis(10), fixture.socket.accept()).await.is_err());
    click(&mut dom, &edits, "Continue with Google");
    tokio::join!(bridge_step(&fixture, "POST /v1/login-runs", "awaiting_approval", "one"), until(&mut dom, "Complete Google sign-in"));
    assert_eq!(fixture.starts(), 1);
}

#[tokio::test]
async fn personal_views_launch_only_on_click() {
    lazy(|| member(Workspace::Today)).await;
    lazy(|| member(Workspace::Notifications)).await;
}

#[tokio::test]
async fn today_keeps_mismatch_controls_beside_the_next_workstation() {
    let fixture = Fixture::new().await;
    let mut mismatch = row("one", Failed, 1);
    mismatch["failure_code"] = json!("account_mismatch");
    mismatch["actual_signed_in_account"] = json!("wrong");
    mismatch["can_accept_actual_account"] = json!(true);
    mismatch["verified_at"] = json!(Utc::now());
    mismatch["actual_quota_valid_until"] = json!(Utc::now() + chrono::Duration::minutes(5));
    *fixture.queue.lock().unwrap() = vec![row("two", ActionRequired, 1), mismatch];
    let mut dom = fixture.mount(|| member(Workspace::Today));
    let edits = until(&mut dom, "Keep wrong").await;
    assert!(edits.text.contains("Signed into wrong, expected secondary."));
    assert!(edits.text.contains("alice@two"));
    assert_eq!(edits.buttons.iter().filter(|(label, _)| label == "Continue with Google").count(), 1);
}

#[tokio::test]
async fn three_workstations_reload_cancel_and_advance_without_a_second_launch() {
    let fixture = Fixture::new().await;
    let app = || member(Workspace::Today);
    let mut dom = fixture.mount(app);
    let edits = until(&mut dom, "Continue with Google").await;
    assert!(edits.text.contains("1 of 3 workstations"));
    click(&mut dom, &edits, "Continue with Google");
    tokio::join!(bridge_step(&fixture, "POST /v1/login-runs", "awaiting_approval", "one"), until(&mut dom, "Complete Google sign-in"));
    drop(dom);
    let mut dom = fixture.mount(app);
    let pending = until(&mut dom, "Complete Google sign-in").await;
    assert_eq!(fixture.starts(), 1);
    click(&mut dom, &pending, "Cancel");
    let cancel = format!("POST /v1/login-runs/{}/cancel", fixture.queue.lock().unwrap()[0]["lease_id"].as_str().unwrap());
    let (_, edits) = tokio::join!(bridge_step(&fixture, &cancel, "cancelled", "one"), until(&mut dom, "Continue with Google"));
    assert_eq!(fixture.starts(), 1);
    click(&mut dom, &edits, "Continue with Google");
    tokio::join!(bridge_step(&fixture, "POST /v1/login-runs", "awaiting_approval", "one"), until(&mut dom, "Complete Google sign-in"));
    {
        let mut q = fixture.queue.lock().unwrap();
        q[0]["recovery_state"] = json!("verifying");
        fixture.events.send(json!({"event_id":1,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"verifying","task":q[0]})).unwrap();
    }
    until(&mut dom, "Verifying signed-in Google account").await;
    {
        let mut q = fixture.queue.lock().unwrap();
        let mut first = q.remove(0);
        first["recovery_state"] = json!("authenticated");
        first["verified_account"] = account("secondary", 0.60, 0.75);
        q[0]["recovery_state"] = json!("action_required");
        fixture.events.send(json!({"event_id":2,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"authenticated","task":first})).unwrap();
    }
    let step = until(&mut dom, "Continue with Google").await;
    for expected in ["alice@two", "Signed in as secondary on alice@one", "75% remaining", "60% remaining", "2 of 3 workstations"] {
        assert!(step.text.contains(expected), "{}", step.text);
    }
    for label in ["Continue with Google", "Skip", "Stop"] {
        assert_eq!(step.buttons.iter().filter(|(v, _)| v == label).count(), 1, "{label}: {:?} {}", step.buttons, step.text);
    }
    click(&mut dom, &step, "Stop");
    until(&mut dom, "Resume workstation sign-in").await;
    assert_eq!(fixture.starts(), 2);
}

#[tokio::test]
async fn override_precedes_start_and_unavailable_bridge_releases_the_lease() {
    let fixture = Fixture::new().await;
    let mut dom = fixture.mount(|| member(Workspace::Notifications));
    let edits = until(&mut dom, "Change account").await;
    click(&mut dom, &edits, "Change account");
    let options = until(&mut dom, "alternate").await;
    assert!(!options.text.contains("backup"));
    assert!(options.text.find("alternate").unwrap() < options.text.find("another").unwrap());
    for value in ["64% remaining", "83% remaining", "2099-01-02", "2099-01-06"] {
        assert!(options.text.contains(value));
    }
    click(&mut dom, &options, "alternate");
    until(&mut dom, "Recommended replacement: alternate").await;
    drop(dom);
    let changed: RecoveryTask = serde_json::from_value(fixture.queue.lock().unwrap()[0].clone()).unwrap();
    assert_eq!(fixture.starts(), 0);
    let mut missing = (*fixture.client).clone();
    missing.socket = None;
    let started = missing.submit(&changed, Command::Start).await.unwrap().task;
    assert!(missing.launch(&started, started.lease_id.unwrap()).await.is_err());
    assert_eq!(fixture.client.queue().await.unwrap().tasks[0].recovery_state, ActionRequired);
}

#[tokio::test]
async fn snooze_offers_all_deadlines_and_advances_to_the_next_workstation() {
    let fixture = Fixture::new().await;
    let mut dom = fixture.mount(|| member(Workspace::Today));
    let edits = until(&mut dom, "Snooze").await;
    click(&mut dom, &edits, "Snooze");
    let options = until(&mut dom, "Until quota reset").await;
    for label in ["15 minutes", "1 hour", "Tomorrow"] {
        assert!(options.text.contains(label));
    }
    click(&mut dom, &options, "Until quota reset");
    timeout(Duration::from_secs(2), async {
        loop {
            let _ = dom.dom.render_immediate_to_vec();
            if fixture.queue.lock().unwrap()[0]["recovery_state"] == "waiting" {
                break;
            }
            dom.dom.wait_for_work().await;
        }
    })
    .await
    .unwrap();
    drop(dom);
    assert_eq!(fixture.queue.lock().unwrap()[0]["resume_after"], "2099-01-03T00:00:00Z");
    assert_eq!(fixture.starts(), 0);
    fixture.queue.lock().unwrap()[1]["recovery_state"] = json!("action_required");
    let mut reloaded = fixture.mount(|| member(Workspace::Notifications));
    let step = until(&mut reloaded, "Continue with Google").await;
    assert!(step.text.contains("alice@two") && !step.text.contains("alice@one"));
}

async fn bridge_step(f: &Fixture, verb: &str, phase: &str, host: &str) {
    let (mut stream, _) = timeout(Duration::from_secs(3), f.socket.accept()).await.unwrap().unwrap();
    let mut bytes = vec![];
    let mut buf = [0; 2048];
    let first = f.queue.lock().unwrap()[0].clone();
    let attempt = if phase == "cancelled" { verb.split('/').nth(3).unwrap() } else { first["lease_id"].as_str().unwrap() };
    let start = verb == "POST /v1/login-runs";
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert_ne!(n, 0);
        bytes.extend_from_slice(&buf[..n]);
        let Some((headers, body)) = std::str::from_utf8(&bytes).unwrap().split_once("\r\n\r\n") else { continue };
        assert!(headers.starts_with(&format!("{verb} HTTP/1.1")));
        assert!(headers.contains("authorization: Bearer bridge-only") && !headers.contains("Bearer member"));
        assert!(headers.contains(&format!("origin: {}", f.client.origin)));
        if start {
            let Ok(value) = serde_json::from_str::<Value>(body) else { continue };
            let seconds = value["timeout_seconds"].as_u64().unwrap();
            assert!((295..=300).contains(&seconds));
            assert_eq!(
                value,
                json!({"task_id":first["id"], "attempt_id":attempt, "target_host":host,
                "target_user":"alice","expected_account":"secondary","trigger_kind":"quota_exhausted","timeout_seconds":seconds})
            );
        }
        break;
    }
    stream.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
}

#[tokio::test]
async fn member_click_runs_local_and_remote_through_verification_with_operator_denied() {
    for (host, app) in [
        ("localhost".to_owned(), (|| member(Workspace::Today)) as fn() -> Element),
        ("remote-pc".into(), || member(Workspace::Notifications)),
    ] {
        let f = Fixture::new().await;
        let status = reqwest::Client::new()
            .get(format!("{}/v1/providers/antigravity/accounts", f.client.origin))
            .bearer_auth(&f.client.token)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, 403);
        f.requests.lock().unwrap().clear();
        f.queue.lock().unwrap()[0] = row(&host, ActionRequired, 1);
        let mut dom = f.mount(app);
        until(&mut dom, "Continue with Google").await;
        timeout(Duration::from_secs(2), async {
            while f.events.receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Make an SSE-driven refresh observable without changing the action.
        {
            let mut queue = f.queue.lock().unwrap();
            queue[0]["recommended_account"] = account("secondary", 0.52, 0.71);
            f.events.send(json!({"event_id":1,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"queued","task":queue[0]})).unwrap();
        }
        until(&mut dom, "71% remaining").await;
        assert_eq!(f.starts(), 0);
        assert!(timeout(Duration::from_millis(10), f.socket.accept()).await.is_err());
        drop(dom);
        let mut dom = f.mount(app);
        let ready = until(&mut dom, "Continue with Google").await;
        click(&mut dom, &ready, "Continue with Google");
        tokio::join!(bridge_step(&f, "POST /v1/login-runs", "awaiting_approval", &host), until(&mut dom, "Complete Google sign-in"));
        let mut task = f.queue.lock().unwrap()[0].clone();
        task["recovery_state"] = json!("verifying");
        f.events.send(json!({"event_id":2,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"verifying","task":task})).unwrap();
        until(&mut dom, "Verifying signed-in Google account").await;
        task["recovery_state"] = json!("authenticated");
        task["verified_account"] = account("secondary", 0.47, 0.68);
        f.queue.lock().unwrap().remove(0);
        f.events.send(json!({"event_id":3,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"authenticated","task":task})).unwrap();
        let done = until(&mut dom, "Signed in as secondary").await;
        assert!(done.text.contains("47% remaining") && done.text.contains("68% remaining"), "{}", done.text);
        assert_eq!(f.starts(), 1);
        let paths = f.requests.lock().unwrap();
        assert!(paths.iter().all(|p| !p.ends_with("/complete")));
        assert!(paths.iter().all(|p| !p.starts_with("/v1/providers/")));
    }
}

#[tokio::test]
async fn cancel_stops_the_bridge_and_revokes_the_hub_attempt() {
    let f = Fixture::new().await;
    let mut dom = f.mount(|| member(Workspace::Today));
    let ready = until(&mut dom, "Continue with Google").await;
    click(&mut dom, &ready, "Continue with Google");
    let (_, pending) = tokio::join!(bridge_step(&f, "POST /v1/login-runs", "awaiting_approval", "one"), until(&mut dom, "Cancel"));
    let attempt = f.queue.lock().unwrap()[0]["lease_id"].as_str().unwrap().to_string();
    click(&mut dom, &pending, "Cancel");
    let cancel = format!("POST /v1/login-runs/{attempt}/cancel");
    tokio::join!(bridge_step(&f, &cancel, "cancelled", "one"), until(&mut dom, "Continue with Google"));
    assert!(f.queue.lock().unwrap()[0]["lease_id"].is_null());
    assert_eq!(f.starts(), 1);
}

#[tokio::test]
async fn acknowledge_hides_only_the_notification() {
    let f = Fixture::new().await;
    f.queue.lock().unwrap().truncate(1);
    let mut dom = f.mount(|| member(Workspace::Notifications));
    let ready = until(&mut dom, "Acknowledge").await;
    click(&mut dom, &ready, "Acknowledge");
    timeout(Duration::from_secs(2), async {
        while f.queue.lock().unwrap()[0]["acknowledged_at"].is_null() {
            dom.dom.wait_for_work().await;
            dom.dom.render_immediate_to_vec();
        }
    })
    .await
    .unwrap();
    let item = f.client.queue().await.unwrap().tasks.remove(0);
    assert!(!visible(&item, true, Utc::now()));
    let mut today = f.mount(|| member(Workspace::Today));
    assert!(until(&mut today, "Continue with Google").await.text.contains("alice@one"));
    assert_eq!(f.starts(), 0);
}

#[test]
fn snoozes_hide_failures_and_underlying_waits_only_in_notifications() {
    let now = Utc::now();
    let until = now + chrono::Duration::minutes(15);
    for reason in [None, Some("offline_host"), Some("keyring_locked"), Some("all_accounts_exhausted")] {
        let mut item = row("pc", if reason.is_some() { Waiting } else { Failed }, 1);
        item["wait_reason"] = json!(reason);
        item["snooze_until"] = json!(until);
        let tasks = [serde_json::from_value(item).unwrap()];
        assert!(focused(&tasks, true, now).is_none());
        assert!(focused(&tasks, false, now).is_some());
        assert!(focused(&tasks, true, until).is_some());
    }
}

#[tokio::test]
async fn waiting_snooze_submits_each_deadline_without_starting_login() {
    for (caption, minutes) in [("15 minutes", 15), ("1 hour", 60), ("Tomorrow at 09:00", 1440), ("Until quota reset", 0)] {
        let f = Fixture::new().await;
        *f.queue.lock().unwrap() = vec![row("pc", Waiting, 1)];
        let mut dom = f.mount(|| member(Workspace::Today));
        let ready = until(&mut dom, "Snooze").await;
        click(&mut dom, &ready, "Snooze");
        let choices = until(&mut dom, "Until quota reset").await;
        let before = Utc::now();
        click(&mut dom, &choices, caption);
        until(&mut dom, "Snoozed until").await;
        let at = f.client.queue().await.unwrap().tasks[0].resume_after.unwrap();
        if minutes == 0 {
            assert_eq!(at.to_rfc3339(), "2099-01-03T00:00:00+00:00");
        } else if minutes == 1440 {
            assert_eq!(
                at.with_timezone(&chrono::Local).date_naive(),
                before.with_timezone(&chrono::Local).date_naive().succ_opt().unwrap()
            );
        } else {
            assert_eq!((at - before).num_minutes(), minutes);
        }
        assert_eq!(f.starts(), 0);
    }
}
