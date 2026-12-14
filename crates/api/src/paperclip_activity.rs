use std::sync::Arc;
use std::time::Duration;

use axum::{Json, extract::State as App};
use chrono::Utc;
use contracts::paperclip::{Activity, Execution, Organization, Period, State};
use domain::{DomainError, Hub, ports::PortError, sqlx};
use tokio::sync::Mutex;
use tokio::time::{Instant, MissedTickBehavior, timeout};
use uuid::Uuid;

use crate::{AppState, Caller, R, err};

const DAY: i64 = 86_400_000;
const CADENCE: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct Monitor {
    current: Mutex<Option<(Instant, Arc<Activity>)>>,
    collecting: Mutex<()>,
}

pub(super) async fn get(
    App(state): App<AppState>,
    Caller(actor): Caller,
    axum::Extension(monitor): axum::Extension<Arc<Monitor>>,
) -> R<Activity> {
    if !state.hub.config.can_read_paperclip_activity(&actor) {
        return Err(err(&actor)(DomainError::Forbidden("Paperclip activity access required".into())));
    }
    if let Some((at, activity)) = &*monitor.current.lock().await
        && at.elapsed() < CADENCE * 2
    {
        return Ok(Json((**activity).clone()));
    }
    monitor.collect(&state.hub).await;
    Ok(Json(monitor.current.lock().await.as_ref().map(|(_, data)| (**data).clone()).unwrap_or_default()))
}

pub(super) async fn run(hub: Hub, monitor: Arc<Monitor>) {
    let mut tick = tokio::time::interval(CADENCE);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        monitor.collect(&hub).await;
    }
}

fn transient(error: &PortError) -> bool {
    matches!(error, PortError::Unreachable(_) | PortError::Rejected { status: 408 | 429 | 500..=599, .. })
}

impl Monitor {
    async fn collect(&self, hub: &Hub) {
        let _guard = self.collecting.lock().await;
        let now = Utc::now().timestamp_millis();
        let current = self.current.lock().await;
        if current.as_ref().is_some_and(|(at, _)| at.elapsed() < CADENCE / 2) {
            return;
        }
        let previous = current.as_ref().map(|(_, data)| data.clone());
        drop(current);
        let old =
            || previous.iter().flat_map(|data| &data.organizations).filter(|org| now.saturating_sub(org.current.sampled_at) <= 300_000);
        let mut data = Activity { board_url: hub.paperclip.board_url(), ..Default::default() };
        let directory = timeout(Duration::from_secs(4), hub.paperclip.activity_companies()).await;
        match directory {
            Ok(Ok(companies)) => {
                let mut requests = tokio::task::JoinSet::new();
                let mut companies = companies.into_iter().filter(|c| c.status != "archived");
                loop {
                    while requests.len() < 3 {
                        let Some(company) = companies.next() else { break };
                        let board = hub.paperclip.clone();
                        requests.spawn(async move {
                            let reply = timeout(Duration::from_secs(4), board.work_activity(company.id)).await;
                            (company, reply)
                        });
                    }
                    let Some(response) = requests.join_next().await else { break };
                    let Ok((company, response)) = response else {
                        data.offline = true;
                        continue;
                    };
                    match response {
                        Ok(Ok(mut row)) if row.id == company.id && row.sampled_at.abs_diff(now) <= 60_000 => {
                            let samples = match sample(hub, company.id, row.sampled_at, &row.state).await {
                                Ok(samples) => samples,
                                Err(error) => {
                                    tracing::warn!(%error, "Paperclip activity history unavailable");
                                    row.partial = true;
                                    Vec::new()
                                }
                            };
                            let timeline = timeline(row.sampled_at, samples, &row.executions);
                            data.organizations.push(Organization { current: row, timeline, stale: false });
                        }
                        other => {
                            if (other.is_err() || matches!(&other, Ok(Err(error)) if transient(error)))
                                && let Some(previous) = old().find(|row| row.current.id == company.id)
                            {
                                data.organizations.push(Organization { stale: true, ..previous.clone() });
                            }
                            data.unavailable.push(company.name);
                        }
                    }
                }
            }
            other => {
                data.offline = true;
                if other.is_err() || matches!(&other, Ok(Err(error)) if transient(error)) {
                    data.organizations.extend(old().map(|row| Organization { stale: true, ..row.clone() }));
                }
            }
        }
        data.organizations.sort_by(|a, b| a.current.name.cmp(&b.current.name));
        *self.current.lock().await = Some((Instant::now(), Arc::new(data)));
        if let Err(error) =
            sqlx::query("delete from paperclip_activity_samples where sampled_at < $1").bind(now - DAY - 60_000).execute(&hub.db).await
        {
            tracing::warn!(%error, "Paperclip activity sample expiry failed");
        }
    }
}

async fn sample(hub: &Hub, id: Uuid, now: i64, state: &State) -> Result<Vec<(i64, State)>, sqlx::Error> {
    sqlx::query("insert into paperclip_activity_samples (company_id,sampled_at,state) values ($1,$2,$3) on conflict do nothing")
        .bind(id)
        .bind(now)
        .bind(sqlx::types::Json(state))
        .execute(&hub.db)
        .await?;
    let rows = sqlx::query_as::<_, (i64, sqlx::types::Json<State>)>(
        "select sampled_at,state from paperclip_activity_samples where company_id=$1 and sampled_at between $2 and $3 order by sampled_at",
    )
    .bind(id)
    .bind(now - DAY - 60_000)
    .bind(now)
    .fetch_all(&hub.db)
    .await?;
    Ok(rows.into_iter().map(|(at, state)| (at, state.0)).collect())
}

// Sweep interval boundaries once. Overlapping workers count once, and only
// actual provider receipts may cover a gap in scheduler observations.
fn timeline(now: i64, samples: Vec<(i64, State)>, executions: &[Execution]) -> Vec<Period> {
    let from = now - DAY;
    let mut events = vec![(from, 0, None), (now, 0, None)];
    for (at, state) in samples {
        if at > now || at + 60_000 <= from {
            continue;
        }
        let state = if state == State::Executing { State::Unknown } else { state };
        events.push((at.max(from), 0, Some((state, at + 60_000))));
        events.push(((at + 60_000).min(now), 0, None));
    }
    for run in executions {
        let start = run.start.max(from);
        let end = run.end.unwrap_or(now).min(now);
        if start < end {
            events.push((start, 1, None));
            events.push((end, -1, None));
        }
    }
    events.sort_by_key(|event| event.0);
    let mut result: Vec<Period> = Vec::new();
    let (mut since, mut observed, mut valid_until, mut active) = (from, State::Unknown, from, 0);
    for (at, delta, sample) in events {
        if at > since {
            let state = if active > 0 {
                State::Executing
            } else if since < valid_until {
                observed.clone()
            } else {
                State::Unknown
            };
            if let Some(last) = result.last_mut()
                && last.state == state
            {
                last.end = at;
            } else {
                result.push(Period { start: since, end: at, state });
            }
            since = at;
        }
        active += delta;
        if let Some((state, expires)) = sample {
            observed = state;
            valid_until = expires;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paperclip_timeline_clips_overlaps_and_marks_missed_samples_unknown() {
        let run = |start, end| Execution { start, end, run_id: Uuid::nil(), agent_id: Uuid::nil(), issue: None };
        let rows = timeline(
            DAY,
            vec![(10_000, State::Idle), (40_000, State::Capacity)],
            &[run(-100, Some(12_000)), run(11_000, Some(20_000)), run(DAY - 100, None)],
        );
        assert_eq!(
            rows.into_iter().map(|p| (p.start, p.end, p.state)).collect::<Vec<_>>(),
            vec![
                (0, 20_000, State::Executing),
                (20_000, 40_000, State::Idle),
                (40_000, 100_000, State::Capacity),
                (100_000, DAY - 100, State::Unknown),
                (DAY - 100, DAY, State::Executing),
            ]
        );
        let clipped = timeline(DAY, vec![(-50_000, State::Idle)], &[]);
        assert_eq!(clipped[0], Period { start: 0, end: 10_000, state: State::Idle });
        assert_eq!(clipped[1].state, State::Unknown);
    }
}
