use super::*;
use crate::notifications::{Action, Horizon, Notifications, Queue, RecoveryQueueReadPort, Toast};
use chrono::{DateTime, Local, TimeDelta, Timelike};
use contracts::recovery::{Decision, RecoveryTask};
use ksni::{Tray, menu::MenuItem};
use serde_json::{Value, json};
use std::cell::RefCell;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use uuid::Uuid;

fn now() -> DateTime<Utc> {
    "2026-03-07T18:00:00Z".parse().unwrap()
}

fn task(n: usize, state: &str) -> Value {
    json!({
        "id":Uuid::from_u128(n as u128 + 1), "provider_id":"antigravity", "unix_user":"can",
        "host":(["alpha","bravo","charlie"][n]), "trigger":"quota_exhausted_switch",
        "current_account_id":"a", "recommended_account_id":"b", "quota_state":"exhausted",
        "auth_state":"authenticated", "recovery_state":state, "queued_at":now(),
        "actions":if matches!(state, "queued" | "action_required") { vec!["snooze"] } else { vec![] }
    })
}

#[derive(Default)]
struct Mock {
    rows: RefCell<Vec<Value>>,
    actions: RefCell<Vec<(Uuid, Action)>>,
    calls: RefCell<Vec<(u32, String, String)>>,
    rings: RefCell<Vec<bool>>,
    tags: RefCell<Vec<String>>,
    closes: RefCell<Vec<u32>>,
}

impl Mock {
    async fn show(&self, recovery: &mut Recovery, rows: Vec<Value>) {
        self.rows.replace(rows);
        recovery.refresh(self, self, now()).await.unwrap();
    }

    fn popups(&self) -> usize {
        self.rings.borrow().iter().filter(|ring| **ring).count()
    }
}

impl RecoveryQueueReadPort for Mock {
    async fn queue(&self) -> Result<Queue> {
        Ok(serde_json::from_value(json!({"tasks":*self.rows.borrow(),"next_actionable_task":null}))?)
    }
    async fn action(&self, id: Uuid, action: Action) -> Result<Decision> {
        self.actions.borrow_mut().push((id, action));
        let mut rows = self.rows.borrow_mut();
        let row = rows.iter_mut().find(|r| r["id"] == id.to_string()).unwrap();
        match action {
            Action::AckNotification => row["acknowledged_at"] = json!(now()),
            Action::Snooze { resume_after } => {
                row["snooze_until"] = json!(resume_after);
                if row["recovery_state"] != "failed" {
                    row["recovery_state"] = json!("waiting");
                    row["actions"] = json!([]);
                    row["wait_reason"] = json!("snoozed");
                    row["resume_after"] = json!(resume_after);
                }
            }
        }
        Ok(Decision { task: serde_json::from_value(row.clone())?, next_actionable_task: None, next_actionable_task_id: None })
    }
}

impl Notifications for Mock {
    async fn notify(&self, replace: u32, toast: &Toast, ring: bool) -> Result<u32> {
        self.rings.borrow_mut().push(ring);
        self.tags.borrow_mut().push(toast.tag.clone());
        self.calls.borrow_mut().push((replace, toast.title.clone(), toast.body.clone()));
        Ok(73)
    }
    async fn close(&self, id: u32) -> Result<()> {
        self.closes.borrow_mut().push(id);
        Ok(())
    }
}

#[tokio::test]
async fn burst_replaces_one_group_and_retracts_obsolete_tasks() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let rows = |n| (0..n).map(|i| task(i, if i == 0 { "action_required" } else { "queued" })).collect();
    for n in [1, 2, 3, 3] {
        mock.show(&mut state, rows(n)).await;
        assert_eq!((state.badge.actionable_count, state.badge.queued), (1, n - 1));
    }
    assert_eq!(mock.calls.borrow().iter().map(|c| c.0).collect::<Vec<_>>(), [0, 73, 73]);
    assert_eq!(mock.calls.borrow()[2].2, "alpha, bravo, charlie");
    assert!(mock.tags.borrow().iter().all(|tag| tag == "can:provider-signin-recovery"));
    for state_name in ["awaiting_approval", "verifying"] {
        mock.show(&mut state, vec![task(0, state_name), task(1, "queued"), task(2, "queued")]).await;
        assert!(mock.closes.borrow().is_empty());
        assert_eq!(mock.popups(), 1);
    }
    let mut healed = task(0, "action_required");
    healed["closed_reason"] = json!("recovered_automatically");
    mock.show(&mut state, vec![healed, task(1, "authenticated"), task(2, "action_required")]).await;
    assert_eq!(state.badge.actionable_count, 1);
    assert!(mock.calls.borrow()[3].1.contains("charlie"));
    let mut resolved = task(2, "healthy");
    resolved["closed_reason"] = json!("recovered_automatically");
    mock.show(&mut state, vec![resolved, task(1, "queued")]).await;
    assert_eq!(state.badge.actionable_count, 0);
    assert_eq!(*mock.closes.borrow(), [73]);
    assert_eq!(mock.popups(), 1);
    let all = Mock::default();
    all.show(&mut state, rows(3)).await;
    assert_eq!(all.popups(), 1);
    assert_eq!((state.badge.actionable_count, state.badge.queued), (1, 2));
    assert_eq!(all.calls.borrow().len(), 1);
    assert_eq!(all.calls.borrow()[0].2, "alpha, bravo, charlie");
}

#[tokio::test]
async fn quiet_transitions_and_decision_failures() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    for reason in ["offline_host", "keyring_locked", "all_accounts_exhausted"] {
        let mut row = task(0, "waiting");
        row["wait_reason"] = json!(reason);
        mock.show(&mut state, vec![row]).await;
        assert_eq!((state.badge.actionable_count, state.badge.muted), (0, 1));
    }
    for status in ["queued", "awaiting_approval", "verifying", "authenticated", "healthy", "failed"] {
        mock.show(&mut state, vec![task(0, status)]).await;
        assert!(!state.badge.urgent);
        assert_eq!(state.badge.actionable_count, 0);
    }
    assert_eq!(mock.popups(), 0);
    for code in ["account_mismatch", "account_suspended", "verification_failed"] {
        let mut failed = task(0, "failed");
        failed["failure_code"] = json!(code);
        mock.show(&mut state, vec![failed.clone()]).await;
        assert!(!state.badge.urgent);
        failed["actions"] = json!(["retry"]);
        mock.show(&mut state, vec![failed]).await;
        assert!(state.badge.urgent);
        mock.show(&mut state, vec![task(0, "verifying")]).await;
    }
    assert_eq!(mock.popups(), 3);
    assert_eq!(*mock.closes.borrow(), [73, 73, 73]);
}

#[tokio::test]
async fn cancellation_is_quiet_but_a_new_intervention_can_ring_in_place() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let mut row = task(0, "failed");
    row["actions"] = json!(["retry"]);
    row["failure_code"] = json!("approval_cancelled");
    mock.show(&mut state, vec![row]).await;
    assert_eq!(state.badge.actionable_count, 0);
    let active = task(0, "action_required");
    state.observe(
        &serde_json::from_value(json!({
            "event_id":1, "provider_id":"antigravity", "unix_user":"can", "occurred_at":now(),
            "event_type":"approval_cancelled", "account_id":"a", "task_id":active["id"]
        }))
        .unwrap(),
    );
    mock.show(&mut state, vec![active.clone()]).await;
    assert_eq!(state.badge.actionable_count, 1);
    assert_eq!(mock.popups(), 0);
    mock.show(&mut state, vec![active, task(1, "action_required")]).await;
    let mut failure = task(0, "failed");
    failure["failure_code"] = json!("verification_failed");
    failure["actions"] = json!(["retry"]);
    for _ in 0..2 {
        mock.show(&mut state, vec![failure.clone(), task(1, "action_required")]).await;
    }
    assert_eq!(*mock.rings.borrow(), [true, true]);
    assert_eq!(mock.calls.borrow()[1].0, 73);
}

#[tokio::test]
async fn personal_groups_never_combine_different_owners() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let mut other = task(1, "action_required");
    other["unix_user"] = json!("other");
    mock.rows.replace(vec![task(0, "action_required"), other.clone()]);
    assert!(state.refresh(&mock, &mock, now()).await.is_err());
    assert_eq!(mock.popups(), 0);
    mock.show(&mut state, vec![other]).await;
    assert_eq!(mock.tags.borrow()[0], "other:provider-signin-recovery");
}

#[tokio::test]
async fn concurrent_wakes_ring_once_and_keep_the_active_replacement() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let deadline = now() + TimeDelta::minutes(15);
    let mut a = task(0, "action_required");
    let mut b = task(1, "action_required");
    a["snooze_until"] = json!(deadline);
    b["resume_after"] = json!(deadline);
    mock.show(&mut state, vec![a, b, task(2, "action_required")]).await;
    assert_eq!((state.badge.actionable_count, state.badge.muted), (1, 2));
    for _ in 0..2 {
        state.refresh(&mock, &mock, deadline).await.unwrap();
    }
    assert_eq!(state.badge.actionable_count, 3);
    assert_eq!(*mock.rings.borrow(), [true, true]);
    assert_eq!(mock.calls.borrow()[1].0, 73);
}

#[tokio::test]
async fn retry_revokes_a_future_snooze_on_the_first_successful_refresh() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let mut muted = task(0, "failed");
    muted["actions"] = json!(["retry", "snooze"]);
    mock.show(&mut state, vec![muted]).await;
    state.snooze(&mock, &mock, Uuid::from_u128(1), Horizon::Minutes15, now()).await.unwrap();
    assert_eq!(*mock.closes.borrow(), [73]);
    mock.rows.replace(vec![Value::Null]);
    assert!(state.refresh(&mock, &mock, now()).await.is_err());
    assert_eq!((mock.popups(), state.badge.muted), (1, 1));
    for _ in 0..2 {
        mock.show(&mut state, vec![task(0, "action_required")]).await;
    }
    assert_eq!((mock.popups(), state.badge.actionable_count, state.badge.muted), (2, 1, 0));
}

#[tokio::test]
async fn menu_targets_the_selected_workstation_and_only_offers_real_deadlines() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let mut row = task(1, "action_required");
    row["current_account"] = json!({"account_id":"a","quota_state":"exhausted","neon_quota":{"state":"exhausted","gemini_weekly":{"remaining_fraction":0.,"reset_time":now()+TimeDelta::hours(2)}}});
    mock.show(&mut state, vec![task(0, "action_required"), row]).await;
    let (send, mut input) = mpsc::unbounded_channel();
    let mut item = Item { badge: state.badge, send };
    let mut menu = item.menu();
    let MenuItem::SubMenu(second) = menu.remove(3) else { panic!("missing actions") };
    assert!(second.label.contains("bravo: switch to b"));
    for (index, (horizon, _)) in Horizon::MENU.iter().enumerate() {
        let MenuItem::Standard(action) = &second.submenu[index] else { panic!("missing horizon") };
        assert!(action.enabled);
        (action.activate)(&mut item);
        assert_eq!(input.try_recv().unwrap(), Input::Snooze(Uuid::from_u128(2), *horizon));
    }
    let MenuItem::SubMenu(first) = menu.remove(2) else { panic!("missing actions") };
    let MenuItem::Standard(reset) = &first.submenu[3] else { panic!("missing reset") };
    assert!(!reset.enabled);
}

#[tokio::test]
async fn dismiss_acknowledges_only_visible_tasks_not_the_queue() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let mut reserved = task(0, "action_required");
    reserved["recommended_account_id"] = json!("whisper");
    mock.show(&mut state, vec![reserved.clone()]).await;
    let original = vec![reserved, task(1, "queued")];
    mock.show(&mut state, original.clone()).await;
    assert_eq!(mock.calls.borrow()[1].2, "alpha, bravo");
    assert_eq!(mock.calls.borrow()[1].0, 73);
    for id in [42, 73, 73] {
        state.dismiss(&mock, id).await;
    }
    state.refresh(&mock, &mock, now()).await.unwrap();
    assert_eq!(*mock.actions.borrow(), [(Uuid::from_u128(1), Action::AckNotification)]);
    let mut expected = original;
    expected[0]["acknowledged_at"] = json!(now());
    assert_eq!(*mock.rows.borrow(), expected);
    assert_eq!((state.badge.actionable_count, state.badge.queued), (1, 1));
    assert_eq!(state.badge.entries[0].label, "alpha: switch to whisper");
    assert!(!state.badge.urgent);
    assert_eq!(mock.popups(), 1);
}

#[tokio::test]
async fn expired_groups_do_not_reopen_on_queue_churn_or_leave_stale_hosts() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let a = task(0, "action_required");
    mock.show(&mut state, vec![a.clone()]).await;
    state.group.closed(73);
    mock.show(&mut state, vec![a.clone(), task(1, "queued")]).await;
    assert_eq!(mock.popups(), 1);
    assert!(mock.actions.borrow().is_empty());
    mock.show(&mut state, vec![a.clone(), task(1, "action_required")]).await;
    assert_eq!(mock.popups(), 2);
    mock.show(&mut state, vec![a]).await;
    assert_eq!(*mock.closes.borrow(), [73]);
}

#[test]
fn tomorrow_crosses_dst_and_until_reset_requires_a_future_window() {
    let ny = chrono_tz::America::New_York;
    assert_eq!(Horizon::Tomorrow.deadline(now(), &ny, None), Some("2026-03-08T13:00:00Z".parse().unwrap()));
    let fall = "2026-10-31T12:00:00Z".parse().unwrap();
    assert_eq!(Horizon::Tomorrow.deadline(fall, &ny, None), Some("2026-11-01T14:00:00Z".parse().unwrap()));
    for reset in [None, Some(now())] {
        assert_eq!(Horizon::UntilReset.deadline(now(), &ny, reset), None);
    }
}

#[tokio::test(start_paused = true)]
async fn every_snooze_revalidates_once_after_early_reconnect() {
    for (mode, _) in Horizon::MENU {
        for outcome in ["action_required", "offline_host", "all_accounts_exhausted", "keyring_locked", "healthy", "failed"] {
            let start = Instant::now();
            let clock = || now() + TimeDelta::from_std(start.elapsed()).unwrap();
            let (mock, mut state) = (Mock::default(), Recovery::default());
            let mut active = task(0, "action_required");
            active["current_account"] = json!({"account_id":"a","quota_state":"exhausted","neon_quota":{"state":"exhausted","gemini_5h":{"remaining_fraction":0.,"reset_time":now()+TimeDelta::minutes(34)}}});
            mock.show(&mut state, vec![active.clone()]).await;
            state.snooze(&mock, &mock, Uuid::from_u128(1), mode, now()).await.unwrap();
            assert_eq!(state.badge.actionable_count, 0);
            assert_eq!(*mock.closes.borrow(), [73]);
            let Action::Snooze { resume_after } = mock.actions.borrow()[0].1 else { panic!("expected snooze") };
            match mode {
                Horizon::Minutes15 => assert_eq!(resume_after - now(), TimeDelta::minutes(15)),
                Horizon::Hour => assert_eq!(resume_after - now(), TimeDelta::hours(1)),
                Horizon::UntilReset => assert_eq!(resume_after - now(), TimeDelta::minutes(34)),
                Horizon::Tomorrow => {
                    let local = resume_after.with_timezone(&Local);
                    assert_eq!(local.date_naive(), now().with_timezone(&Local).date_naive().succ_opt().unwrap());
                    assert_eq!(local.time().num_seconds_from_midnight(), 9 * 3600);
                }
            }
            state.refresh(&mock, &mock, clock()).await.unwrap();
            assert_eq!(state.delay(resume_after - TimeDelta::seconds(7)), Duration::from_secs(7));
            assert_eq!((state.badge.actionable_count, state.badge.muted, state.badge.urgent), (0, 1, false));
            assert_eq!(*mock.closes.borrow(), [73]);
            assert_eq!(mock.popups(), 1);
            tokio::time::advance((resume_after - clock()).to_std().unwrap() - Duration::from_secs(1)).await;
            state.refresh(&mock, &mock, clock()).await.unwrap();
            assert_eq!(state.delay(clock()), Duration::from_secs(1));
            assert_eq!((mock.popups(), state.badge.actionable_count, state.badge.muted), (1, 0, 1));
            match outcome {
                "offline_host" | "all_accounts_exhausted" | "keyring_locked" => {
                    active["recovery_state"] = json!("waiting");
                    active["wait_reason"] = json!(outcome);
                }
                "failed" => {
                    active["recovery_state"] = json!("failed");
                    active["failure_code"] = json!("account_mismatch");
                }
                _ => active["recovery_state"] = json!(outcome),
            }
            mock.rows.replace(vec![active]);
            tokio::time::advance(state.delay(clock())).await;
            assert_eq!(clock(), resume_after);
            for _ in 0..2 {
                state.refresh(&mock, &mock, clock()).await.unwrap();
                assert_eq!(mock.popups(), if outcome == "action_required" { 2 } else { 1 }, "{mode:?} {outcome}");
            }
        }
    }
}

#[test]
fn activation_opens_only_the_personal_today_deep_link() {
    let (send, mut input) = mpsc::unbounded_channel();
    let mut item = Item { badge: Default::default(), send };
    let idle = item.icon_pixmap().remove(0).data;
    item.badge.actionable_count = 3;
    item.badge.muted = 1;
    assert_ne!(idle, item.icon_pixmap().remove(0).data);
    assert!(item.tool_tip().title.contains("3 actionable · 0 queued · 1 waiting or snoozed"));
    assert!(input.try_recv().is_err());
    item.activate(0, 0);
    assert_eq!(input.try_recv().unwrap(), Input::Open);
    let MenuItem::Standard(review) = item.menu().remove(0) else { panic!("review entry missing") };
    assert_eq!(review.label, "Review & Continue");
    (review.activate)(&mut item);
    assert_eq!(input.try_recv().unwrap(), Input::Open);
    let command = desktop::console();
    assert_eq!(command.as_std().get_program(), "fleetix-hub-desktop");
    assert_eq!(command.as_std().get_args().collect::<Vec<_>>(), ["--workspace", "today"]);
    assert!(command.as_std().get_envs().any(|(key, value)| key == "HUB_RECOVERY_TRAY_TOKEN_FILE" && value.is_none()));
}

#[tokio::test]
async fn forbidden_credentials_never_establish_a_personal_session() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Personal::new(&format!("http://{}", listener.local_addr().unwrap()), "rejected").unwrap();
    let mut state = Recovery::default();
    let desktop = Mock::default();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
        }
        reader.get_mut().write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n").await.unwrap();
    };
    let (_, result) = tokio::join!(server, state.refresh(&client, &desktop, now()));
    assert!(source::denied(&result.unwrap_err()));
    assert!(!state.has_snapshot());
    assert_eq!(desktop.popups(), 0);
}

#[tokio::test]
async fn personal_requests_only_no_operator_paths_or_redirects() {
    for bad in ["https://hub/v1/providers/antigravity/accounts", "http://example.org", "https://owner@hub/", "https://hub/?token=oops"] {
        assert!(Personal::new(bad, "personal").is_err());
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let client = Personal::new(&origin, "personal").unwrap();
    let row: RecoveryTask = serde_json::from_value(task(0, "action_required")).unwrap();
    let id = row.id;
    let server = async {
        let decision = json!({"task":row,"next_actionable_task":null}).to_string();
        let event =
            json!({"event_id":8,"occurred_at":now(),"provider_id":"antigravity","account_id":"a","event_type":"snoozed","task":row});
        for (path, payload, response) in [
            ("GET /v1/me/recovery/queue".into(), None, json!({"tasks":[row]}).to_string()),
            ("GET /v1/me/recovery/events".into(), None, format!(": heartbeat\n\nid: 8\nevent: recovery\ndata: {event}\n\n")),
            (format!("POST /v1/me/recovery/tasks/{id}/action"), Some(json!({"action":"ack_notification"})), decision.clone()),
            (format!("POST /v1/me/recovery/tasks/{id}/action"), Some(json!({"action":"snooze","resume_after":now()})), decision),
            ("GET /v1/me/recovery/queue".into(), None, String::new()),
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") {
                assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
            }
            assert!(headers.starts_with(&format!("{path} HTTP/1.1")));
            assert!(headers.contains("authorization: Bearer personal\r\n"));
            if let Some(expected) = payload {
                let size = headers.lines().find_map(|l| l.strip_prefix("content-length: ")).unwrap().parse().unwrap();
                let mut bytes = vec![0; size];
                reader.read_exact(&mut bytes).await.unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
            }
            let status = if response.is_empty() { "307 Temporary Redirect\r\nLocation: /v1/operator" } else { "200 OK" };
            reader
                .get_mut()
                .write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes(),
                )
                .await
                .unwrap();
        }
    };
    let requests = async {
        assert_eq!(client.queue().await.unwrap().tasks[0], row);
        let (dirty, mut rx) = mpsc::channel(2);
        client.events(&dirty).await.unwrap();
        assert!(rx.try_recv().unwrap().is_none());
        assert_eq!(rx.try_recv().unwrap().unwrap().event_id, 8);
        for action in [Action::AckNotification, Action::Snooze { resume_after: now() }] {
            assert_eq!(client.action(id, action).await.unwrap().task, row);
        }
        assert!(client.queue().await.err().unwrap().to_string().contains("307"));
    };
    tokio::join!(server, requests);
}

#[tokio::test]
async fn activating_grouped_toast_keeps_queued_handoffs_quiet_until_failure() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    mock.show(&mut state, vec![task(0, "action_required"), task(1, "queued"), task(2, "queued")]).await;
    assert_eq!(mock.popups(), 1);
    state.dismiss(&mock, 1).await;
    mock.show(&mut state, vec![task(0, "awaiting_approval"), task(1, "queued"), task(2, "queued")]).await;
    assert_eq!(mock.popups(), 1);
    mock.show(&mut state, vec![task(1, "action_required"), task(2, "queued")]).await;
    assert_eq!(mock.popups(), 1);
    let mut failed = task(1, "failed");
    failed["failure_code"] = json!("account_mismatch");
    failed["actions"] = json!(["retry", "accept_actual_account", "snooze"]);
    mock.show(&mut state, vec![failed, task(2, "queued")]).await;
    assert_eq!(mock.popups(), 2);
}

#[tokio::test(start_paused = true)]
async fn sse_burst_coalesces_from_first_event_without_delaying_a_wake() {
    let (mock, mut state) = (Mock::default(), Recovery::default());
    let (tx, mut rx) = mpsc::channel(3);
    let start = Instant::now();
    let burst = async {
        for i in 0..3 {
            let row = task(i, "action_required");
            let event = serde_json::from_value(json!({
                "event_id": i, "occurred_at": now(), "provider_id": "antigravity", "account_id": "a",
                "event_type": "action_required", "task": row
            }))
            .unwrap();
            mock.rows.borrow_mut().push(row);
            tx.send(Some(event)).await.unwrap();
            sleep(Duration::from_millis(150)).await;
        }
    };
    let mut tick = std::pin::pin!(sleep(Duration::from_secs(60)));
    tokio::join!(burst, refresh_due(tick.as_mut(), &mut rx, &mut state));
    assert_eq!(start.elapsed(), Duration::from_millis(500));
    state.refresh(&mock, &mock, now()).await.unwrap();
    assert_eq!(mock.calls.borrow().len(), 1);
    assert_eq!(mock.calls.borrow()[0].2, "alpha, bravo, charlie");
    assert_eq!(state.badge.actionable_count, 3);

    tx.send(None).await.unwrap();
    tick.as_mut().reset(start + Duration::from_millis(600));
    refresh_due(tick, &mut rx, &mut state).await;
    assert_eq!(start.elapsed(), Duration::from_millis(600));
}
