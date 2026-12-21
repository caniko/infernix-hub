//! Personal sign-in alerts. Run without HUB_TOKEN/HUB_TOKEN_FILE, with
//! HUB_URL and HUB_RECOVERY_TRAY_TOKEN_FILE. TZ selects the operator's local zone.
mod desktop;
#[path = "notifications/recovery_policy.rs"]
mod policy;
mod source;
#[cfg(test)]
mod tests;
#[path = "notifications/recovery_wake.rs"]
mod wake;

use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use desktop::{Desktop, Input, Item};
use futures_util::StreamExt;
use ksni::TrayMethods;
use source::{Personal, RecoveryQueueSource};
use tokio::{sync::mpsc, time::sleep};
use wake::Recovery;

async fn listen(source: &impl RecoveryQueueSource, dirty: mpsc::Sender<()>) {
    loop {
        if let Err(error) = source.events(&dirty).await {
            eprintln!("recovery stream disconnected: {error}");
        }
        sleep(Duration::from_secs(5)).await;
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let source = Personal::from_env()?;
    let desktop = Desktop::connect().await?;
    let mut signals = desktop.0.receive_all_signals().await?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let (send, mut input) = mpsc::unbounded_channel();
    let handle = Item { badge: Default::default(), send }.assume_sni_available(true).spawn().await?;
    let (dirty, mut changes) = mpsc::channel(1);
    let stream = listen(&source, dirty);
    tokio::pin!(stream);
    let mut state = Recovery::default();
    let mut next = Duration::ZERO;
    loop {
        let tick = sleep(next);
        tokio::pin!(tick);
        loop {
            let event = tokio::select! {
                _ = &mut stream, if state.has_snapshot() => unreachable!(),
                _ = &mut tick => break,
                Some(()) = changes.recv() => break,
                Some(action) = input.recv() => action,
                Some(message) = signals.next() => match desktop::signal(message) {
                    Some(event) => event,
                    None => continue,
                },
                _ = tokio::signal::ctrl_c() => Input::Quit,
                _ = terminate.recv() => Input::Quit,
            };
            match event {
                Input::Quit => {
                    handle.shutdown().await;
                    return state.group.retract(&desktop).await;
                }
                Input::Activate(id) if !state.group.active(id) => continue,
                Input::Open | Input::Activate(_) => {
                    tokio::spawn(async {
                        if let Err(error) = desktop::console().status().await {
                            eprintln!("opening Personal Console: {error}");
                        }
                    });
                    if let Input::Activate(id) = event {
                        state.dismiss(&source, id).await;
                        break;
                    }
                }
                Input::Dismiss(id) if state.group.active(id) => {
                    state.dismiss(&source, id).await;
                    break;
                }
                Input::Dismiss(_) => (),
                Input::Expire(id) => {
                    state.group.closed(id);
                }
                Input::Snooze(id, mode) => {
                    if let Err(error) = state.snooze(&source, id, mode, Utc::now()).await {
                        eprintln!("snoozing sign-in: {error}");
                    }
                    break;
                }
            }
        }
        next = match state.refresh(&source, &desktop).await {
            Ok(()) => state.delay(Utc::now()),
            Err(error) if source::denied(&error) => {
                handle.shutdown().await;
                state.group.retract(&desktop).await?;
                return Err(error);
            }
            Err(error) => {
                eprintln!("refreshing sign-in recovery: {error}");
                Duration::from_secs(5)
            }
        };
        handle.update(|item| item.badge.clone_from(&state.badge)).await;
    }
}
