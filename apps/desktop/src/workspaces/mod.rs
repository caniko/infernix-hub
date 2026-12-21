//! One module per workspace. Each renders the compact context list and the
//! central work surface; the inspector is shared chrome in `main.rs`.

pub mod calendar;
pub mod fleet;
pub mod individual;
pub mod intelligence;
pub mod library;
pub mod mail;
pub mod news;
pub mod notifications;
pub mod paperclip;
pub mod projects;
pub mod providers;
mod recovery;
pub mod relationships;
pub mod studio;
pub mod today;

use contracts::{ListPage, ListPageQuery};
use dioxus::prelude::*;

use crate::state::{Loaded, UiError};

/// Keep the polled first page for other workspaces. Fetch continuation pages
/// only for the open list, and never render a late response for another cursor.
fn use_list_paging<T, F, Fut>(first: Signal<Loaded<ListPage<T>>>, fetch: F) -> (Memo<Loaded<ListPage<T>>>, Element)
where
    T: Clone + PartialEq + 'static,
    F: Fn(ListPageQuery) -> Fut + Clone + 'static,
    Fut: Future<Output = Result<ListPage<T>, UiError>> + 'static,
{
    let mut cursors = use_signal(Vec::<String>::new);
    let mut continuation = use_signal(|| None);
    // Poll the selected cursor serially. Only navigation cancels a request;
    // refreshes of page one cannot interrupt a continuation.
    use_resource(move || {
        let cursor = cursors.read().last().cloned();
        let fetch = fetch.clone();
        async move {
            let Some(cursor) = cursor else { return };
            loop {
                let result = fetch(ListPageQuery { limit: None, cursor: Some(cursor.clone()) }).await;
                continuation.set(Some((cursor.clone(), result)));
                tokio::time::sleep(std::time::Duration::from_millis(crate::api::POLL_INTERVAL_MS)).await;
            }
        }
    });
    let page = use_memo(move || {
        let cursors = cursors.read();
        let Some(cursor) = cursors.last() else { return first.cloned() };
        match continuation.read().as_ref() {
            Some((loaded, Ok(page))) if loaded == cursor => Loaded::ready(page.clone()),
            Some((loaded, Err(error))) if loaded == cursor => {
                let mut page = Loaded::default();
                page.failed(error.clone());
                page
            }
            _ => Loaded::default(),
        }
    });
    let next = page.read().data.as_ref().and_then(|page| page.next_cursor.clone());
    let index = cursors.read().len();
    let controls = rsx! {
        if index > 0 || next.is_some() {
            nav { class: "row", aria_label: "List pages",
                button { class: "btn secondary btn-xs", disabled: index == 0,
                    onclick: move |_| { cursors.write().pop(); }, "Previous" }
                span { "Page {index + 1}" }
                button { class: "btn secondary btn-xs", disabled: next.is_none(),
                    onclick: move |_| {
                        if let Some(cursor) = next.as_ref() {
                            let mut cursors = cursors.write();
                            if cursors.len() == index {
                                cursors.push(cursor.clone());
                            }
                        }
                    },
                    "Next"
                }
            }
        }
    };
    (page, controls)
}
