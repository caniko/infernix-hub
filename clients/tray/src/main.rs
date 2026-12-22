//! Personal sign-in alerts. Run without HUB_TOKEN/HUB_TOKEN_FILE, with
//! HUB_URL and HUB_RECOVERY_TRAY_TOKEN_FILE. TZ selects the user's local zone.
mod desktop;
mod notifications;
mod source;
#[cfg(test)]
mod tests;

use std::{pin::Pin, time::Duration};

use anyhow::Result;
use chrono::Utc;
use desktop::{Desktop, Input, Item};
use futures_util::StreamExt;
use ksni::TrayMethods;
use notifications::{Recovery, RecoveryNotificationEvent};
use source::Personal;
use tokio::{
    sync::mpsc,
    time::{Instant, Sleep, sleep},
};

const BURST: Duration = Duration::from_millis(500);

async fn listen(source: &Personal, dirty: mpsc::Sender<Option<RecoveryNotificationEvent>>) -> Result<()> {
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        if let Err(error) = source.events(&dirty).await {
            if source::denied(&error) {
                return Err(error);
            }
            eprintln!("recovery stream disconnected: {error}");
        }
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = Duration::from_secs(1);
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn refresh_due(mut tick: Pin<&mut Sleep>, changes: &mut mpsc::Receiver<Option<RecoveryNotificationEvent>>, state: &mut Recovery) {
    loop {
        tokio::select! {
            _ = &mut tick => return,
            Some(change) = changes.recv() => {
                if let Some(event) = change {
                    state.observe(&event);
                }
                // Bound the burst from its first event; never postpone an
                // earlier snooze deadline or starve a busy personal queue.
                let deadline = Instant::now() + BURST;
                if tick.deadline() > deadline {
                    tick.as_mut().reset(deadline);
                }
            }
        }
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
    let (dirty, mut changes) = mpsc::channel(32);
    let stream = listen(&source, dirty);
    tokio::pin!(stream);
    let mut state = Recovery::default();
    let mut next = Duration::ZERO;
    loop {
        let tick = sleep(next);
        tokio::pin!(tick);
        loop {
            let event = tokio::select! {
                result = &mut stream, if state.has_snapshot() => {
                    handle.shutdown().await;
                    state.group.retract(&desktop).await?;
                    return result;
                }
                _ = refresh_due(tick.as_mut(), &mut changes, &mut state) => break,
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
                    let mut command = desktop::console();
                    tokio::spawn(async move {
                        if let Err(error) = command
                            .status()
                            .await
                            .and_then(|status| if status.success() { Ok(()) } else { Err(std::io::Error::other(status.to_string())) })
                        {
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
                    if let Err(error) = state.snooze(&source, &desktop, id, mode, Utc::now()).await {
                        eprintln!("snoozing sign-in: {error}");
                    }
                    handle.update(|item| item.badge.clone_from(&state.badge)).await;
                    break;
                }
            }
        }
        next = match state.refresh(&source, &desktop, Utc::now()).await {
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
