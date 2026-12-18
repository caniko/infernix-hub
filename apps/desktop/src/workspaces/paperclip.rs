use std::collections::BTreeMap;
use std::time::Duration;

use contracts::{
    client::HubClient,
    paperclip::{Activity, CompanyActivity, Organization, State},
};
use dioxus::prelude::*;
use uuid::Uuid;

use crate::{
    api::{FLEET_POLL_SECS, open_external, timed},
    format::rel_time,
    state::{Loaded, Store, Workspace},
};

fn label(state: &State) -> (&'static str, &'static str) {
    match state {
        State::Executing => ("Executing", "ok"),
        State::Preparing => ("Preparing", "info"),
        State::Idle => ("Actionable idle", "bad"),
        State::Capacity => ("Waiting for capacity", "warn"),
        State::Blocked => ("Blocked", "warn"),
        State::Uncommissioned => ("Not commissioned", "warn"),
        State::Paused => ("Paused", "info"),
        State::NoDemand => ("No demand", "text-dim"),
        State::Unknown => ("Unknown", "text-muted"),
    }
}

fn duration(ms: i64) -> String {
    let mins = ms.max(0) / 60_000;
    if mins > 59 {
        format!("{}h {:02}m", mins / 60, mins % 60)
    } else if ms > 0 && mins == 0 {
        "<1m".into()
    } else {
        format!("{mins}m")
    }
}

fn elapsed(org: &Organization, state: State) -> i64 {
    org.timeline.iter().filter(|slice| slice.state == state).map(|slice| slice.end - slice.start).sum()
}

fn running(row: &CompanyActivity) -> usize {
    row.executions.iter().filter(|run| run.end.is_none()).count()
}

fn ago(at: Option<i64>) -> String {
    at.and_then(|ms| u64::try_from(ms).ok()).map(rel_time).unwrap_or_else(|| "Not observed".into())
}

fn failure_count(row: &CompanyActivity) -> u32 {
    row.days.last().map_or(0, |day| day.failed)
}

#[component]
pub fn PaperclipView() -> Element {
    let client = use_context::<HubClient>();
    let store = use_context::<Store>();
    let principal = use_memo(move || {
        let status = store.status.read();
        let current = status.data.as_ref()?;
        (Workspace::Paperclip.available(Some(current)) && status.error.as_ref().is_none_or(|e| !matches!(e.status, Some(401 | 403))))
            .then_some(current.principal.id)
    });
    let mut loaded = use_signal(Loaded::<Activity>::default);
    let mut selected = use_signal(|| None::<Uuid>);
    let filter = use_signal(|| "All".to_owned());
    let sort = use_signal(|| "Organization".to_owned());
    use_resource(move || {
        let user = principal();
        let client = client.clone();
        async move {
            loaded.set(Loaded::default());
            selected.set(None);
            let Some(user) = user else { return };
            loop {
                let result = timed(client.paperclip_activity()).await;
                if *principal.peek() != Some(user) {
                    return;
                }
                match result {
                    Ok(data) => loaded.set(Loaded::ready(data)),
                    Err(error) => {
                        // Do not keep showing a live run or a free slot after
                        // the Hub has stopped answering or revoked the role.
                        loaded.set(Loaded::default());
                        loaded.write().failed(error);
                    }
                }
                tokio::time::sleep(Duration::from_secs(FLEET_POLL_SECS)).await;
            }
        }
    });
    let read = loaded.read();
    if principal().is_none() {
        return rsx! { main { class: "work", "Paperclip activity access required." } };
    }
    let Some(data) = &read.data else {
        return rsx! { main { class: "work", role: "status", if read.loading { "Reading Paperclip…" } else { "Could not read Paperclip activity. Retrying in 30 seconds." } } };
    };
    activity_panel(data, selected, filter, sort)
}

fn activity_panel(data: &Activity, mut selected: Signal<Option<Uuid>>, mut filter: Signal<String>, mut sort: Signal<String>) -> Element {
    let mut pools = BTreeMap::new();
    let (mut active, mut ready, mut blocked, mut done, mut failed, mut idle) = (0, 0, 0, 0, 0, 0);
    for org in data.organizations.iter().filter(|org| !org.stale) {
        let row = &org.current;
        if let Some(pool) = &row.capacity {
            pools.insert(pool.id, pool.available);
        }
        active += running(row);
        ready += row.ready;
        blocked += row.blocked;
        done += row.completed;
        failed += failure_count(row);
        idle += elapsed(org, State::Idle);
    }
    let slots = if pools.is_empty() { "Unknown".into() } else { pools.values().sum::<u32>().to_string() };
    let partial = data.offline || !data.unavailable.is_empty() || data.organizations.iter().any(|o| o.stale || o.current.partial);
    let mut rows: Vec<_> = data
        .organizations
        .iter()
        .filter(|org| match filter.read().as_str() {
            "Idle" => org.current.state == State::Idle && !org.stale,
            "Inactive" => running(&org.current) == 0 && !org.stale,
            "Failures" => failure_count(&org.current) > 0,
            _ => true,
        })
        .collect();
    match sort.read().as_str() {
        "Oldest wait" => rows.sort_by_key(|org| org.current.pending.first().map_or(i64::MAX, |r| r.since)),
        "Idle time" => rows.sort_by_key(|org| std::cmp::Reverse(elapsed(org, State::Idle))),
        "Completed" => rows.sort_by_key(|org| std::cmp::Reverse(org.current.completed)),
        _ => rows.sort_by_key(|org| &org.current.name),
    }
    let detail = rows.iter().find(|org| Some(org.current.id) == selected()).or(rows.first());
    rsx! {
        main { class: "work pc-work stack",
            if partial {
                p { class: "notice-bar err", role: "status", "Incomplete or stale observations. Check timestamps. " {data.unavailable.join(", ")} }
            }
            if data.organizations.is_empty() {
                p { role: "status", if partial { "Paperclip activity unavailable." } else { "No accessible Paperclip organizations." } }
            } else {
                dl { class: "pc-totals",
                    for (title, value) in [("Executing",active.to_string()),("Slots free",slots),("Ready",ready.to_string()),("Blocked",blocked.to_string()),("Done · 24h",done.to_string()),("Failures · UTC today",failed.to_string()),("Org idle · 24h",duration(idle))] {
                        div { dt { "{title}" } dd { "{value}" } }
                    }
                }
                div { class: "row pc-filters",
                    for choice in ["All", "Idle", "Inactive", "Failures"] {
                        button { class: "filter-chip", aria_pressed: *filter.read() == choice, onclick: move |_| filter.set(choice.into()), "{choice}" }
                    }
                    label { "Sort by " select { value: "{sort}", onchange: move |event| sort.set(event.value()),
                        for key in ["Organization", "Oldest wait", "Idle time", "Completed"] { option { value: key, "{key}" } }
                    } }
                }
                section { class: "pc-list", aria_label: "Organizations",
                    div { class: "pc-line pc-labels", for text in ["Organization", "Activity", "Running", "Ready", "Blocked", "Done · 24h", "Busy · 24h", "Last work"] { span { "{text}" } } }
                    for org in &rows {
                        {let row = &org.current;
                        let id = row.id;
                        let (status, tone) = if org.stale { ("Stale", "warn") } else { label(&row.state) };
                        let busy = duration(elapsed(org, State::Executing));
                        let last = if running(row) > 0 { "At sample".into() } else { ago(row.executions.iter().filter_map(|r| r.end).max()) };
                        rsx! { button { key: "{id}", class: "pc-line", aria_pressed: detail.is_some_and(|o| o.current.id == id), onclick: move |_| selected.set(Some(id)),
                            strong { "{row.name}" }
                            span { style: "color:var(--{tone})", "{status}" }
                            for (name,value) in [("Running",running(row).to_string()),("Ready",row.ready.to_string()),("Blocked",row.blocked.to_string()),("Done",row.completed.to_string()),("Busy",busy),("Last work",last)] {
                                span { small { "{name} " } "{value}" }
                            }
                        } }}
                    }
                    if rows.is_empty() { p { "No organizations match this filter." } }
                }
                if let Some(org) = detail { {organization(org, data.board_url.as_deref())} }
            }
        }
    }
}

fn organization(org: &Organization, board: Option<&str>) -> Element {
    let row = &org.current;
    let known = 86_400_000 - elapsed(org, State::Unknown);
    let utilization =
        if known > 0 { format!("{:.1}% busy", 100.0 * elapsed(org, State::Executing) as f64 / known as f64) } else { "No coverage".into() };
    let max = row.days.iter().flat_map(|day| [day.completed, day.succeeded, day.failed, day.retries]).max().unwrap_or(1).max(1);
    let agent_name = |id| row.agents.iter().find(|a| a.id == id).map_or("Unknown agent", |a| a.name.as_str());
    rsx! {
        section { class: "pc-detail stack", aria_label: "Organization details",
            div { class: "row", h2 { "{row.name}" } span { class: "muted", "Sampled " {ago(Some(row.sampled_at))} " · last completion " {ago(row.last_completed)} } }
            if org.stale { p { role: "status", "Last known state, not live." } }
            if row.held > 0 { p { class: "notice-bar err", "Awaiting verified cleanup: {row.held}" } }
            div { class: "pc-plot",
                h3 { "Last 24 hours" }
                p { "{utilization} · " {duration(known)} " observed · " {duration(elapsed(org,State::Idle))} " actionable idle" }
                div { class: "pc-strip", role: "img", aria_label: "Organization activity over 24 hours, oldest first",
                    for slice in &org.timeline {
                        {let (status,tone) = label(&slice.state);
                        let width = slice.end - slice.start;
                        rsx! { span { style: "flex:{width};background:var(--{tone})", title: "{status} · {duration(width)}" } }}
                    }
                }
                div { class: "row pc-legend",
                    for state in [State::Executing,State::Preparing,State::Idle,State::Capacity,State::Blocked,State::Uncommissioned,State::Paused,State::NoDemand,State::Unknown] {
                        {let (name,tone) = label(&state); let ms = elapsed(org,state);
                        rsx! { if ms > 0 { span { i { style: "background:var(--{tone})" } "{name} {duration(ms)}" } } }}
                    }
                }
            }
            div { class: "pc-plot",
                h3 { "Outcomes · 14 UTC days" }
                p { class: "muted", "Scale: 0–{max} per day. Failures exclude recovered retries." }
                div { class: "row pc-legend", for (name,tone) in [("Issues done","ok"),("Successful runs","info"),("Failures","bad"),("Retries","honey")] {
                    span { i { style: "background:var(--{tone})" } "{name}" }
                } }
                div { class: "pc-days",
                    for day in &row.days {
                        div { class: "pc-day", tabindex: "0", title: "{day.date} · {day.completed} done · {day.succeeded} succeeded · {day.failed} failed · {day.retries} retries · {day.recovered} recovered · {day.waits} waits",
                            div { for (value,tone) in [(day.completed,"ok"),(day.succeeded,"info"),(day.failed,"bad"),(day.retries,"honey")] {
                                i { style: "height:{100.0 * value as f64 / max as f64}%;background:var(--{tone})" }
                            } }
                            small { {day.date.rsplit('-').next().unwrap_or_default()} }
                        }
                    }
                }
            }
            h3 { "Work now · {row.queued} queued · {row.review} in review" }
            for run in row.executions.iter().filter(|r| r.end.is_none()) {
                div { class: "row", strong { {agent_name(run.agent_id)} } "Executing · {duration(row.sampled_at - run.start)}" {links(board,row,run.agent_id,run.run_id,run.issue.as_deref())} }
            }
            div { class: "row pc-legend", for (reason,count) in &row.reasons { span { {reason.replace('_', " ")} ": {count}" } } }
            if !row.pending.is_empty() { details {
                summary { "Oldest pending runs ({row.pending.len()} shown)" }
                for pending in &row.pending { div { class: "row pc-task", {agent_name(pending.agent_id)} " · " {pending.reason.replace('_'," ")} " · {duration(row.sampled_at - pending.since)}" {links(board,row,pending.agent_id,pending.run_id,pending.issue.as_deref())} } }
            } }
            h3 { "Agents · last 24 hours" }
            for agent in &row.agents {
                {let runs = row.executions.iter().filter(|r| r.agent_id == agent.id);
                let count = runs.clone().count();
                let time = runs.map(|r| r.end.unwrap_or(row.sampled_at) - r.start.max(row.sampled_at - 86_400_000)).sum();
                let url = board.map(|base| format!("{base}/{}/agents/{}", row.prefix, agent.id));
                rsx! { div { class: "row pc-task",
                    if let Some(url) = url {
                        button { class: "btn secondary", onclick: move |_| open_external(&url), "{agent.name}" }
                    } else { strong { "{agent.name}" } }
                    "{agent.status} · executions: {count} · {duration(time)} · succeeded: {agent.succeeded} · failed attempts: {agent.failed}"
                } }}
            }
        }
    }
}

fn links(board: Option<&str>, row: &CompanyActivity, agent: Uuid, run: Uuid, issue: Option<&str>) -> Element {
    let Some(base) = board else {
        return rsx! { span { {issue.unwrap_or("Company work")} } };
    };
    let url = format!("{base}/{}/agents/{agent}/runs/{run}", row.prefix);
    let task = format!("{base}/{}/issues/{}", row.prefix, issue.unwrap_or_default());
    rsx! {
        if let Some(key) = issue { button { class: "btn secondary", onclick: move |_| open_external(&task), "{key}" } }
        button { class: "btn secondary", onclick: move |_| open_external(&url), "Open run" }
    }
}
