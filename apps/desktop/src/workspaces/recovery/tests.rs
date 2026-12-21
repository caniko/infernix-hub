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
        "trigger":"quota_exhausted_switch", "queued_at":Utc::now(), "queue_position":position,
        "actions":["start","snooze","skip","override_account","prioritize","retry","accept_actual_account","cancel_approval"],
        "eligible_overrides":["alternate"], "quota_reset_at":"2099-01-03T00:00:00Z",
        "recommended_quota":{"weekly_remaining_percent":75, "weekly_reset_at":"2099-01-04T00:00:00Z"},
        "coverage_gaps":[{"host":"laptop", "unix_user":"alice", "last_known_account":"backup", "reason":"offline_host"}]
    })
}

fn render(value: Value) -> String {
    fn root(item: RecoveryTask) -> Element {
        rsx! { TaskRow { item, mask: false, disabled: false, send: |_| {} } }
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
                "Quota exhausted",
                "switch to secondary",
                "75% weekly remaining",
                "2099-01-04",
                "Change account",
                "laptop",
                "reserved",
                "Unchecked PCs",
            ],
            "Prioritize",
        ),
        (AwaitingApproval, &["Complete sign-in for secondary in your browser", "Cancel"], "Skip"),
        (Verifying, &["Checking signed-in Google account and Neon 5h/weekly quota…"], "Cancel"),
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
    reauth["trigger"] = json!("credential_reauth");
    reauth["expected_account"] = json!("main");
    assert!(render(reauth).contains("Session expired — reauthenticate main"));
    for (reason, phrase) in [
        ("keyring_locked", "Desktop keyring locked"),
        ("offline_host", "PC offline"),
        ("all_accounts_exhausted", "All accounts exhausted — earliest reset 2099-01-04"),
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
    assert!(conflict.contains("Signed into wrong instead of secondary") && conflict.contains("Retry with secondary"));
    assert!(!conflict.contains("Keep wrong"));
    value["actual_account_conflict_free"] = json!(true);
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
    }
}

impl Fixture {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let path = std::env::temp_dir().join(format!("{}.sock", Uuid::new_v4()));
        let socket = UnixListener::bind(&path).unwrap();
        let client = Arc::new(Personal { hub: HubClient::new(&base, "member"), token: "member".into(), origin: base, socket: Some(path) });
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
                        } else {
                            let task = &mut q[0];
                            assert!(path.contains(task["id"].as_str().unwrap()));
                            if path.ends_with("/start") {
                                assert_eq!(body, json!({}));
                                task["recovery_state"] = json!("awaiting_approval");
                                task["lease_id"] = json!(Uuid::new_v4());
                                task["lease_expires_at"] = json!(Utc::now() + chrono::TimeDelta::minutes(5));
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
    until(&mut dom, "Complete sign-in").await;
    assert_eq!(fixture.starts(), 1);
    let (mut stream, _) = timeout(Duration::from_secs(1), fixture.socket.accept()).await.unwrap().unwrap();
    let (headers, descriptor) = timeout(Duration::from_secs(2), async {
        let mut bytes = vec![];
        let mut buf = [0; 4096];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            assert_ne!(n, 0);
            bytes.extend_from_slice(&buf[..n]);
            if let Some((head, body)) = std::str::from_utf8(&bytes).unwrap().split_once("\r\n\r\n")
                && let Ok(value) = serde_json::from_str::<Value>(body)
            {
                break (head.to_string(), value);
            }
        }
    })
    .await
    .unwrap();
    assert!(headers.starts_with("POST /launch HTTP/1.1\r\n"));
    assert!(headers.contains(&format!("origin: {}", fixture.client.origin)));
    assert!(!headers.to_lowercase().contains("authorization"));
    stream.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n").await.unwrap();
    let q = fixture.queue.lock().unwrap();
    assert_eq!(
        descriptor,
        json!({"task_id":q[0]["id"], "attempt_id":q[0]["lease_id"],
        "target_host":"one", "target_user":"alice", "expected_account":"secondary"})
    );
}

#[tokio::test]
async fn personal_views_launch_only_on_click() {
    lazy(|| member(Workspace::Today)).await;
    lazy(|| member(Workspace::Notifications)).await;
}

#[tokio::test]
async fn three_workstations_reload_cancel_and_advance_without_a_second_launch() {
    let fixture = Fixture::new().await;
    let app = || member(Workspace::Today);
    let mut dom = fixture.mount(app);
    let edits = until(&mut dom, "Continue with Google").await;
    assert!(edits.text.contains("1 of 3 workstations"));
    click(&mut dom, &edits, "Continue with Google");
    until(&mut dom, "Complete sign-in").await;
    drop(dom);
    let mut dom = fixture.mount(app);
    let pending = until(&mut dom, "Complete sign-in").await;
    assert_eq!(fixture.starts(), 1);
    click(&mut dom, &pending, "Cancel");
    let edits = until(&mut dom, "Continue with Google").await;
    assert_eq!(fixture.starts(), 1);
    click(&mut dom, &edits, "Continue with Google");
    until(&mut dom, "Complete sign-in").await;
    {
        let mut q = fixture.queue.lock().unwrap();
        q[0]["recovery_state"] = json!("verifying");
        fixture.events.send(json!({"event_id":1,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"verifying","task":q[0]})).unwrap();
    }
    until(&mut dom, "Checking signed-in Google account").await;
    {
        let mut q = fixture.queue.lock().unwrap();
        let mut first = q.remove(0);
        first["recovery_state"] = json!("authenticated");
        first["verified_quota"] = json!({"weekly_remaining_percent":75, "remaining_5h_percent":60});
        q[0]["recovery_state"] = json!("action_required");
        fixture.events.send(json!({"event_id":2,"occurred_at":Utc::now(),"provider_id":"antigravity","account_id":"main","event_type":"authenticated","task":first})).unwrap();
    }
    let step = until(&mut dom, "alice@two").await;
    for expected in ["Signed in as secondary on one · 75% weekly remaining", "2 of 3 workstations"] {
        assert!(step.text.contains(expected), "{}", step.text);
    }
    for label in ["Continue with Google", "Skip", "Snooze"] {
        assert_eq!(step.buttons.iter().filter(|(v, _)| v == label).count(), 1);
    }
    assert!(step.text.contains("Finish"));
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
    click(&mut dom, &options, "alternate");
    until(&mut dom, "switch to alternate").await;
    drop(dom);
    let changed: RecoveryTask = serde_json::from_value(fixture.queue.lock().unwrap()[0].clone()).unwrap();
    assert_eq!(fixture.starts(), 0);
    let mut missing = (*fixture.client).clone();
    missing.socket = None;
    let started = missing.submit(&changed, Command::Start).await.unwrap();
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
