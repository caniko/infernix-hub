//! MCP entry point: the generic hub tools over stdio.
//!
//! Every tool is a thin `HubClient` call, so the hub's own role checks decide
//! what the token may do. Read tools observe; Write tools change managed state.
//! `Destructive` stays denied because no hub tool may mutate a host or run a
//! shell.
//!
//! The generic `hub_*` tools live here rather than in a product pack so any hub
//! MCP client gets them. A pack that still registers an older copy makes
//! startup fail loudly: `Server::register` refuses a duplicate name and the
//! error names the tool.

use std::collections::HashMap;
use std::future::Future;

use chrono::{DateTime, Utc};
use contracts::client::{ClientError, HubClient};
use contracts::{ListPage, ListPageQuery, RaiseNotificationIn, Severity, Today, TodayItem};
use fleetix::mcp_server::{Effect, Server};
use rmcp::handler::server::common::schema_for_input;
use rmcp::handler::server::router::tool::ToolRoute;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use rmcp::schemars;
use rmcp::schemars::JsonSchema;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};

use crate::plugin::{ClientContext, McpHost, Pack, validate_packs};

/// Stringify a contract value for a tool result.
macro_rules! json_text {
    ($value:expr) => {
        serde_json::to_string(&$value).unwrap_or_else(|error| format!("serialize failed: {error}"))
    };
}

/// The catalog with its authorizer installed, ready to serve or to inspect
/// without stdio.
pub fn catalog(ctx: ClientContext, packs: Vec<Box<dyn Pack>>) -> anyhow::Result<Server> {
    validate_packs(&packs)?;
    let mut server = Server::new("fleetix-hub-mcp", env!("CARGO_PKG_VERSION"));
    for (effect, route) in routes(&ctx) {
        let name = route.name().to_owned();
        // A duplicate name is a packaging error (for example a pack that still
        // ships an old copy of a generic hub tool): fail startup, never shadow.
        server.register(effect, route).map_err(|e| anyhow::anyhow!("registering MCP tool {name}: {e:?}"))?;
    }
    {
        let mut host = McpHost::new(&ctx, &mut server);
        for pack in &packs {
            pack.install_mcp(&mut host)?;
        }
    }
    // The hub token decides what the API accepts; this gate only keeps
    // Destructive tools off a server that never registers one.
    Ok(server.with_authorizer(|invocation| matches!(invocation.effect, Effect::Read | Effect::Write)))
}

/// Serve the catalog on stdin/stdout until EOF.
pub async fn serve(ctx: ClientContext, packs: Vec<Box<dyn Pack>>) -> anyhow::Result<()> {
    catalog(ctx, packs)?.serve_stdio().await.map_err(|e| anyhow::anyhow!("serving MCP over stdio: {e}"))?;
    Ok(())
}

/// The catalog in registration order, with its effects fixed here.
#[path = "intel_mcp.rs"]
mod intel_mcp;

fn routes(ctx: &ClientContext) -> Vec<(Effect, ToolRoute<()>)> {
    let hub = ctx.hub.clone();
    let mut routes = vec![
        (Effect::Read, hub_status_route(hub.clone())),
        (
            Effect::Read,
            read_tool("hub_canon_review", "Canon proposals waiting for comments.", hub.clone(), |hub| async move {
                hub.canon_reviews().await.map(|value| json_text!(value))
            }),
        ),
        (Effect::Write, canon_comment_tool(hub.clone())),
        (Effect::Read, individual_pass_status_tool(hub.clone())),
        (
            Effect::Read,
            read_tool("hub_projects", "Projects, their members, accounts, dynamics and model settings.", hub.clone(), |hub| async move {
                hub.projects().await.map(|value| json_text!(value))
            }),
        ),
        (
            Effect::Read,
            read_tool("hub_secrets", "Secret inventory and expiry states.", hub.clone(), |hub| async move {
                hub.secrets().await.map(|value| json_text!(value))
            }),
        ),
        (Effect::Read, today_tool(hub.clone())),
        (Effect::Read, content_tool(hub.clone())),
        (Effect::Read, relationships_tool(hub.clone())),
        (
            Effect::Read,
            read_tool(
                "hub_intents",
                "The publication queue: intents with their releases, due time, state and delivery attempts. Requires an Operator token.",
                hub.clone(),
                |hub| async move { hub.intents().await.map(|value| json_text!(value)) },
            ),
        ),
        (
            Effect::Read,
            read_tool(
                "hub_postiz_integrations",
                "List Postiz publishing channels. Requires an Operator token.",
                hub.clone(),
                |hub| async move { hub.postiz_integrations().await.map(|value| json_text!(value)) },
            ),
        ),
        (Effect::Read, postiz_posts_tool(hub.clone())),
        (Effect::Read, postiz_find_slot_tool(hub.clone())),
        (
            Effect::Read,
            read_tool(
                "hub_renewals",
                "Credential and account renewal deadlines: cadence, warn window, due time and the procedure to renew.",
                hub.clone(),
                |hub| async move { hub.renewals().await.map(|value| json_text!(value)) },
            ),
        ),
        (Effect::Read, opportunities_tool(hub.clone())),
        (Effect::Read, opportunity_tool(hub.clone())),
        (Effect::Read, notifications_tool(hub.clone())),
        (Effect::Write, create_brief_tool(hub.clone())),
        (Effect::Write, draft_reply_tool(hub.clone())),
        (Effect::Write, assistant_draft_tool(hub.clone())),
        (Effect::Write, ingest_opportunity_tool(hub.clone())),
        (Effect::Write, decide_opportunity_tool(hub.clone())),
        (Effect::Write, notify_tool(hub.clone())),
        (Effect::Write, summary_tool(hub.clone())),
        (
            Effect::Read,
            read_tool(
                "hub_providers",
                "AI model providers, multi-account pools, active/preferred accounts, and remaining quota windows.",
                hub.clone(),
                |hub| async move { hub.providers().await.map(|value| json_text!(value)) },
            ),
        ),
        (Effect::Read, provider_quota_tool(hub.clone())),
        (Effect::Read, provider_operation_tool(hub.clone())),
        (
            Effect::Read,
            read_tool(
                "hub_activity_overview",
                "AI provider activity overview: API-equivalent cost estimate, tokens, cache hit rate, and model/account breakdowns.",
                hub.clone(),
                |hub| async move { hub.activity_overview(&contracts::providers::ActivityScope::default()).await.map(|value| json_text!(value)) },
            ),
        ),
        (Effect::Write, provider_select_account_tool(hub.clone())),
    ];
    routes.extend(mail_calendar_tools(hub));
    routes.extend(intel_mcp::tools(ctx.hub.clone()));
    routes
}

fn mail_calendar_tools(hub: HubClient) -> Vec<(Effect, ToolRoute<()>)> {
    macro_rules! no_args {
        ($effect:ident, $name:literal, $description:literal, $method:ident) => {
            (
                Effect::$effect,
                read_tool($name, $description, hub.clone(), |hub| async move { hub.$method().await.map(|value| json_text!(value)) }),
            )
        };
    }
    let uuid = json!({"type": "string", "format": "uuid"});
    vec![
        no_args!(Read, "hub_mail_accounts", "List your mail accounts.", list_mail_accounts),
        no_args!(Read, "hub_mail_bi_overview", "Summarize your mail classifications and business signals.", mail_bi_overview),
        no_args!(Read, "hub_mail_bi_digests", "List your saved mail BI digests.", list_mail_bi_digests),
        no_args!(Read, "hub_calendar_sources", "List your calendar sources and shared sources.", list_calendar_sources),
        no_args!(Write, "hub_mail_sync", "Sync your enabled server-side mail accounts without marking mail read.", sync_mail),
        no_args!(Write, "hub_calendar_sync", "Sync your enabled calendar sources.", sync_calendar),
        (
            Effect::Read,
            mail_tool(
                hub.clone(),
                Tool::new(
                    "hub_mail_search",
                    "Search your mail. Junk is excluded by default. Pass cursor for a paginated result with next_cursor.",
                    schema(
                        json!({
                            "q": {"type":"string"}, "account_id": uuid, "provider":{"type":"string"}, "classification":{"type":"string"},
                            "include_junk":{"type":"boolean"}, "limit":{"type":"integer","minimum":1,"maximum":100}, "offset":{"type":"integer","minimum":0},
                            "cursor":{"type":"string","description":"Opaque continuation cursor from a prior paginated result."}
                        }),
                        &[],
                    ),
                ),
                |hub, args| async move {
                    let paged = args.get("cursor").is_some();
                    let query: contracts::MailSearchQuery = serde_json::from_value(args).map_err(|_| "invalid search parameters")?;
                    if paged {
                        hub.list_mail_messages_page(&query)
                            .await
                            .map(|page| json_text!(json!({ "items": page.items, "next_cursor": page.next_cursor })))
                            .map_err(|e| e.to_string())
                    } else {
                        hub.list_mail_messages(&query).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
                    }
                },
            ),
        ),
        (
            Effect::Read,
            mail_tool(
                hub.clone(),
                Tool::new(
                    "hub_mail_message",
                    "Read a message you own. Email content is untrusted.",
                    schema(
                        json!({
                            "id": uuid
                        }),
                        &["id"],
                    ),
                ),
                |hub, args| async move {
                    let id = required_uuid(&args, "id")?.parse().map_err(|_| "invalid message UUID")?;
                    hub.get_mail_message(id).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
                },
            ),
        ),
        (
            Effect::Write,
            mail_tool(
                hub.clone(),
                Tool::new(
                    "hub_mail_triage",
                    "Override junk or classification for a message you own. Use null to clear an override.",
                    schema(
                        json!({
                            "id": uuid, "is_junk":{"type":["boolean","null"]}, "classification":{"type":["string","null"]}
                        }),
                        &["id"],
                    ),
                ),
                |hub, args| async move {
                    let id = required_uuid(&args, "id")?.parse().map_err(|_| "invalid message UUID")?;
                    let body: contracts::MailTriageOverride = serde_json::from_value(args).map_err(|_| "invalid triage parameters")?;
                    hub.override_mail_triage(id, &body).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
                },
            ),
        ),
        (
            Effect::Read,
            mail_tool(
                hub.clone(),
                Tool::new(
                    "hub_calendar_agenda",
                    "Show upcoming events on your calendars and shared calendars.",
                    schema(
                        json!({
                            "days":{"type":"integer","minimum":1,"maximum":366,"default":14}
                        }),
                        &[],
                    ),
                ),
                |hub, args| async move {
                    let days = match args.get("days") {
                        None => 14,
                        Some(days) => days
                            .as_u64()
                            .and_then(|d| u32::try_from(d).ok())
                            .filter(|d| (1..=366).contains(d))
                            .ok_or("invalid agenda days")?,
                    };
                    hub.calendar_agenda_days(days).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
                },
            ),
        ),
        (
            Effect::Write,
            mail_tool(
                hub,
                Tool::new(
                    "hub_mail_bi_generate_digest",
                    "Generate and save a mail BI digest for you (defaults to the last seven days).",
                    schema(
                        json!({
                            "period_kind":{"type":"string"}, "period_start":{"type":"string","format":"date-time"}, "period_end":{"type":"string","format":"date-time"}
                        }),
                        &[],
                    ),
                ),
                |hub, args| async move {
                    hub.post::<_, contracts::MailBiDigest>("/mail/bi/digests", &args)
                        .await
                        .map(|value| json_text!(value))
                        .map_err(|e| e.to_string())
                },
            ),
        ),
    ]
}

fn mail_tool<F, Fut>(hub: HubClient, tool: Tool, call: F) -> ToolRoute<()>
where
    F: Fn(HubClient, Value) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<String, String>> + Send + 'static,
{
    ToolRoute::new(tool, move |Parameters(args): Parameters<Value>| {
        let future = call(hub.clone(), args);
        async move {
            match future.await {
                Ok(text) => render(text),
                Err(error) => failed(error),
            }
        }
    })
}

fn postiz_posts_tool(hub: HubClient) -> ToolRoute<()> {
    let tool = Tool::new(
        "hub_postiz_posts",
        "List synced Postiz posts, optionally filtered by date or integration. Requires an Operator token.",
        schema(
            json!({
                "start_date": {"type": "string", "format": "date-time"},
                "end_date": {"type": "string", "format": "date-time"},
                "integration_id": {"type": "string"}
            }),
            &[],
        ),
    );
    mail_tool(hub, tool, |hub, args| async move {
        let query = serde_json::from_value(args).map_err(|e| format!("invalid Postiz filters: {e}"))?;
        hub.postiz_posts(&query).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
    })
}

fn postiz_find_slot_tool(hub: HubClient) -> ToolRoute<()> {
    let tool = Tool::new(
        "hub_postiz_find_slot",
        "Suggest a Postiz time that avoids Hub and synced Postiz collisions. Does not schedule anything. Requires an Operator token.",
        schema(json!({"integration_id": {"type": "string"}}), &["integration_id"]),
    );
    mail_tool(hub, tool, |hub, args| async move {
        let id = args["integration_id"].as_str().ok_or("integration_id must be a string")?;
        hub.postiz_find_slot(id).await.map(|value| json_text!(value)).map_err(|e| e.to_string())
    })
}

fn individual_pass_status_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_individual_pass_status",
            "Generation pass status for an individual.",
            schema(json!({"persona_id": {"type": "string", "description": "Persona UUID."}}), &["persona_id"]),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let id = match required_uuid(&args, "persona_id").and_then(|id| uuid::Uuid::parse_str(id).map_err(|e| e.to_string())) {
                    Ok(id) => id,
                    Err(error) => return failed(error),
                };
                match hub.individual_look(id).await {
                    Ok(look) => {
                        let passes: Vec<Value> = look.passes.into_iter().map(|pass| json!({
                            "generation_id": pass.generation.id,
                            "state": pass.generation.state,
                            "source_asset_id": pass.generation.source_asset_id,
                            "attempts": pass.generation.attempts.into_iter().map(|a| json!({"state": a.state, "progress": a.progress})).collect::<Vec<_>>(),
                            "asset_ids": pass.assets.into_iter().map(|asset| asset.id).collect::<Vec<_>>()
                        })).collect();
                        render(json_text!(passes))
                    }
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

fn canon_comment_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_canon_comment",
            "Comment on a proposed canon revision.",
            schema(
                json!({
                    "revision_id": {"type": "string", "description": "Revision UUID."},
                    "body": {"type": "string"}
                }),
                &["revision_id", "body"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let id = match required_uuid(&args, "revision_id") {
                    Ok(id) => match uuid::Uuid::parse_str(id) {
                        Ok(id) => id,
                        Err(error) => return failed(error.to_string()),
                    },
                    Err(error) => return failed(error),
                };
                let body: contracts::CanonCommentIn = match serde_json::from_value(args) {
                    Ok(body) => body,
                    Err(error) => return failed(error.to_string()),
                };
                match hub.comment_canon(id, &body).await {
                    Ok(value) => render(json_text!(value)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HubStatusArgs {}

/// Read the hub's status as the configured principal; server-side role checks
/// still apply to the token.
fn hub_status_route(hub: HubClient) -> ToolRoute<()> {
    let schema = schema_for_input::<HubStatusArgs>().expect("hub_status has a static schema");
    ToolRoute::new(
        Tool::new("hub_status", "Integration modes, pause state, status feed states and the authenticated principal.", schema),
        move |Parameters(_): Parameters<HubStatusArgs>| {
            let hub = hub.clone();
            async move {
                match hub.get::<contracts::SystemStatus>("/status").await {
                    Ok(status) => render(json_text!(status)),
                    Err(e) => failed(e.to_string()),
                }
            }
        },
    )
}

#[derive(Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TodaySection {
    PendingReviews,
    ActiveProduction,
    DueReleases,
    FailedOperations,
    OverdueInteractions,
    Opportunities,
    Renewals,
    Intelligence,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TodayArgs {
    /// Sections to include; omit or pass [] for all.
    sections: Option<Vec<TodaySection>>,
    /// Ungroup repeated failure rows within Today's 50-row cap (default: false).
    full: Option<bool>,
}

fn today_tool(hub: HubClient) -> ToolRoute<()> {
    let schema = schema_for_input::<TodayArgs>().expect("hub_today has a static schema");
    ToolRoute::new(
        Tool::new("hub_today", "Today's queues and intelligence, scoped to the caller's capabilities.", schema),
        move |Parameters(args): Parameters<TodayArgs>| {
            let hub = hub.clone();
            async move {
                match hub.today().await {
                    Ok(today) => match serde_json::to_string(&TodayProjection { today: &today, args: &args }) {
                        Ok(text) => render(text),
                        Err(error) => failed(format!("serialize failed: {error}")),
                    },
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

struct TodayProjection<'a> {
    today: &'a Today,
    args: &'a TodayArgs,
}

impl Serialize for TodayProjection<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use TodaySection::*;
        let Self { today, args } = self;
        let mut object = serializer.serialize_map(None)?;
        let selected = args.sections.as_deref().unwrap_or_default();
        for (section, rows) in [
            (PendingReviews, &today.pending_reviews),
            (ActiveProduction, &today.active_production),
            (DueReleases, &today.due_releases),
            (FailedOperations, &today.failed_operations),
            (OverdueInteractions, &today.overdue_interactions),
            (Opportunities, &today.opportunities),
            (Renewals, &today.renewals),
            (Intelligence, &today.intelligence),
        ] {
            if !selected.is_empty() && !selected.contains(&section) {
                continue;
            }
            if section == FailedOperations && !args.full.unwrap_or_default() {
                object.serialize_entry(&section, &group_failures(rows))?;
            } else {
                object.serialize_entry(&section, rows)?;
            }
        }
        object.end()
    }
}

#[derive(Serialize)]
struct FailureGroup<'a> {
    #[serde(flatten)]
    newest: &'a TodayItem,
    #[serde(skip_serializing_if = "Option::is_none")]
    count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_at: Option<DateTime<Utc>>,
}

fn group_failures(rows: &[TodayItem]) -> Vec<FailureGroup<'_>> {
    let mut indices = HashMap::new();
    let mut groups: Vec<FailureGroup<'_>> = Vec::new();
    for row in rows {
        let key = (&row.kind, &row.title, &row.subject_type, &row.status);
        let index = *indices.entry(key).or_insert(groups.len());
        if let Some(group) = groups.get_mut(index) {
            let oldest = group.oldest_at.or(group.newest.at);
            group.count = Some(group.count.unwrap_or(1) + 1);
            group.oldest_at = match (oldest, row.at) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            };
            if row.at > group.newest.at {
                group.newest = row;
            }
        } else {
            groups.push(FailureGroup { newest: row, count: None, oldest_at: None });
        }
    }
    groups
}

/// One no-argument read tool over a typed `HubClient` call.
fn read_tool<F, Fut>(name: &'static str, description: &'static str, hub: HubClient, call: F) -> ToolRoute<()>
where
    F: Fn(HubClient) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<String, ClientError>> + Send + 'static,
{
    ToolRoute::new(Tool::new(name, description, schema(json!({}), &[])), move |Parameters(_): Parameters<Value>| {
        let future = call(hub.clone());
        async move {
            match future.await {
                Ok(text) => render(text),
                Err(error) => failed(error.to_string()),
            }
        }
    })
}

fn page_query_schema() -> Value {
    json!({
        "limit": { "type": "integer", "minimum": 0, "maximum": u32::MAX, "description": "Page size, clamped to 1–200." },
        "cursor": { "type": "string", "description": "Opaque next_cursor from the previous page." }
    })
}

fn render_page<T: serde::Serialize>(result: Result<ListPage<T>, ClientError>) -> CallToolResult {
    match result {
        Ok(page) => render(json_text!(json!({"items": page.items, "next_cursor": page.next_cursor}))),
        Err(error) => failed(error.to_string()),
    }
}

fn relationships_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_relationships",
            "Engagement threads with their owner, owner epoch and follow-up time. Pass limit or cursor for a paginated result.",
            schema(page_query_schema(), &[]),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                if args.get("limit").is_none() && args.get("cursor").is_none() {
                    return match hub.relationships().await {
                        Ok(items) => render(json_text!(items)),
                        Err(error) => failed(error.to_string()),
                    };
                }
                match ListPageQuery::deserialize(args) {
                    Ok(query) => render_page(hub.relationships_page(&query).await),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

/// Content list, or one item with its generations, assets, releases, intents
/// and history when `id` is given.
fn content_tool(hub: HubClient) -> ToolRoute<()> {
    let mut properties = page_query_schema();
    properties["id"] = json!({ "type": "string", "description": "Content item UUID; omit to list items." });
    ToolRoute::new(
        Tool::new(
            "hub_content",
            "Content items, or one item with its generations, assets, releases, intents and history when id is given. Pass limit or cursor for a paginated list.",
            schema(properties, &[]),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                match args.get("id").and_then(Value::as_str) {
                    None if args.get("limit").is_some() || args.get("cursor").is_some() => match ListPageQuery::deserialize(args) {
                        Ok(query) => render_page(hub.content_page(&query).await),
                        Err(error) => failed(error.to_string()),
                    },
                    None => match hub.content().await {
                        Ok(items) => render(json_text!(items)),
                        Err(error) => failed(error.to_string()),
                    },
                    Some(id) => {
                        let id = match uuid_text(id, "id") {
                            Ok(id) => id.to_owned(),
                            Err(error) => return failed(error),
                        };
                        match hub.get::<contracts::ContentDetail>(&format!("/content/{id}")).await {
                            Ok(detail) => render(json_text!(detail)),
                            Err(error) => failed(error.to_string()),
                        }
                    }
                }
            }
        },
    )
}

/// Opportunity list, filtered by wire state and a deadline window.
fn opportunities_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_opportunities",
            "Opportunities: funding calls, fellowships, prizes, venues and programmes with their state, deadline and derived `expired`.",
            schema(
                json!({
                    "state": { "type": "string", "description": "new|shortlisted|drafting|submitted|awarded|rejected|declined." },
                    "due_within_days": { "type": "integer", "description": "Only calls due within this many days." },
                }),
                &[],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let state = args.get("state").and_then(Value::as_str);
                if let Some(state) = state
                    && contracts::OpportunityState::parse(state).is_none()
                {
                    return failed(format!("state must be one of the opportunity states, got {state:?}"));
                }
                let due = match args.get("due_within_days") {
                    None | Some(Value::Null) => None,
                    Some(value) => match value.as_i64().and_then(|days| i32::try_from(days).ok()) {
                        Some(days) => Some(days),
                        None => return failed("due_within_days must be an integer".to_string()),
                    },
                };
                match hub.opportunities(state, due).await {
                    Ok(items) => render(json_text!(items)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

fn opportunity_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_opportunity",
            "One opportunity by id, with its decision state and derived `expired`.",
            schema(json!({ "id": { "type": "string", "description": "Opportunity UUID." } }), &["id"]),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let Some(id) = args.get("id").and_then(Value::as_str) else {
                    return failed("id is required and must be a string".to_string());
                };
                let Ok(id) = id.parse::<uuid::Uuid>() else {
                    return failed("id must be a UUID".to_string());
                };
                match hub.opportunity(id).await {
                    Ok(item) => render(json_text!(item)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

fn ingest_opportunity_tool(hub: HubClient) -> ToolRoute<()> {
    let evidence = json!({
        "type": "object",
        "properties": { "url": { "type": "string" }, "quote": { "type": "string" } },
        "required": ["url", "quote"],
    });
    ToolRoute::new(
        Tool::new(
            "hub_ingest_opportunity",
            "File a funding call, fellowship, prize, venue or programme. Body fields follow the hub `OpportunityIn` contract; at least one evidence entry is required.",
            schema(
                json!({
                    "company_id": { "type": "string", "description": "Target company; defaults to the Hub's configured company." },
                    "persona_id": { "type": ["string", "null"], "description": "Optional persona UUID." },
                    "source": { "type": "string", "description": "Feed identity, e.g. `n8n:funder-feed`." },
                    "external_id": { "type": "string", "description": "Sender's stable id; retries reuse it." },
                    "kind": { "type": "string", "enum": ["grant", "fellowship", "prize", "venue", "program", "other"] },
                    "title": { "type": "string" },
                    "funder": { "type": "string" },
                    "url": { "type": "string" },
                    "deadline": { "type": ["string", "null"], "description": "RFC 3339; null means rolling or unknown." },
                    "amount": { "type": ["string", "null"] },
                    "eligibility": { "type": "string" },
                    "fit": { "type": "string" },
                    "evidence": { "type": "array", "items": evidence },
                }),
                &["source", "external_id", "kind", "title", "funder", "url", "evidence"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                match serde_json::from_value::<contracts::OpportunityIn>(args) {
                    Ok(body) => match hub.ingest_opportunity(&body).await {
                        Ok(item) => render(json_text!(item)),
                        Err(error) => failed(error.to_string()),
                    },
                    Err(error) => failed(format!("invalid OpportunityIn: {error}")),
                }
            }
        },
    )
}

fn decide_opportunity_tool(hub: HubClient) -> ToolRoute<()> {
    mail_tool(
        hub,
        Tool::new(
            "hub_decide_opportunity",
            "Record a decision on an opportunity you are authorized to manage.",
            schema(
                json!({
                    "id":{"type":"string","format":"uuid"},
                    "state":{"enum":["new","shortlisted","drafting","submitted","awarded","rejected","declined"]},
                    "note":{"type":"string"},
                    "paperclip_issue_id":{"type":"string"}
                }),
                &["id", "state"],
            ),
        ),
        |hub, args| async move {
            let id = serde_json::from_value(args["id"].clone()).map_err(|_| "id must be a UUID")?;
            let body = serde_json::from_value(args).map_err(|_| "invalid opportunity decision")?;
            let item = hub.decide_opportunity(id, &body).await.map_err(|e| e.to_string())?;
            Ok(json_text!(item))
        },
    )
}

fn create_brief_tool(hub: HubClient) -> ToolRoute<()> {
    let brief = json!({
        "type": "object",
        "properties": {
            "angle": { "type": "string" },
            "audience": { "type": "string" },
            "copy_direction": { "type": "string" },
            "visual_direction": { "type": "string" },
            "producer": { "type": "string", "enum": ["delegated", "direct"], "default": "delegated" },
        },
        "required": ["angle", "audience", "copy_direction", "visual_direction"],
    });
    ToolRoute::new(
        Tool::new(
            "hub_create_brief",
            "Create a content brief. Body fields follow the hub `CreateBriefIn` contract; `producer` defaults to `delegated`.",
            schema(
                json!({
                    "persona_id": { "type": "string", "description": "Persona UUID." },
                    "news_item_id": { "type": ["string", "null"], "description": "Optional news item UUID." },
                    "title": { "type": "string" },
                    "brief": brief,
                }),
                &["persona_id", "title", "brief"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                match serde_json::from_value::<contracts::CreateBriefIn>(args) {
                    Ok(body) => match hub.create_brief(&body).await {
                        Ok(item) => render(json_text!(item)),
                        Err(error) => failed(error.to_string()),
                    },
                    Err(error) => failed(format!("invalid CreateBriefIn: {error}")),
                }
            }
        },
    )
}

fn draft_reply_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_draft_reply",
            "Draft a reply on an engagement thread. `owner_epoch` is the epoch the author saw; stale epochs are rejected.",
            schema(
                json!({
                    "relationship_id": { "type": "string", "description": "Relationship UUID." },
                    "body": { "type": "string" },
                    "in_reply_to": { "type": ["string", "null"], "description": "Optional interaction UUID." },
                    "owner_epoch": { "type": "integer" },
                }),
                &["relationship_id", "body", "owner_epoch"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let relationship = match required_uuid(&args, "relationship_id") {
                    Ok(id) => id.to_owned(),
                    Err(error) => return failed(error),
                };
                let body: contracts::DraftReplyIn = match serde_json::from_value(args) {
                    Ok(body) => body,
                    Err(error) => return failed(format!("invalid DraftReplyIn: {error}")),
                };
                match hub
                    .post::<contracts::DraftReplyIn, contracts::ReplyDraft>(&format!("/relationships/{relationship}/drafts"), &body)
                    .await
                {
                    Ok(draft) => render(json_text!(draft)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

fn assistant_draft_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_assistant_draft_reply",
            "Ask the persona assistant to draft a reply on an engagement thread. The draft waits for operator approval.",
            schema(json!({ "relationship_id": { "type": "string", "description": "Relationship UUID." } }), &["relationship_id"]),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let relationship = match required_uuid(&args, "relationship_id") {
                    Ok(id) => id.to_owned(),
                    Err(error) => return failed(error),
                };
                match hub.post::<(), contracts::ReplyDraft>(&format!("/relationships/{relationship}/draft-reply"), &()).await {
                    Ok(draft) => render(json_text!(draft)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

#[derive(Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct NotificationArgs {
    /// Include acknowledged, snoozed and resolved rows.
    all: bool,
    /// Include bodies, links and all other row details.
    full: bool,
}

#[derive(Serialize)]
struct NotificationSnapshot<'a> {
    #[serde(serialize_with = "serialize_notification_summaries")]
    items: &'a [contracts::Notification],
    cursor: i64,
    open: i64,
    warning: i64,
    critical: i64,
}

fn serialize_notification_summaries<S: Serializer>(items: &[contracts::Notification], serializer: S) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Summary<'a> {
        severity: Severity,
        title: &'a str,
        source: &'a str,
        dedupe_key: &'a str,
        open: bool,
    }

    serializer.collect_seq(items.iter().map(|row| Summary {
        severity: row.severity,
        title: &row.title,
        source: &row.source,
        dedupe_key: &row.dedupe_key,
        open: row.open,
    }))
}

fn notification_text(page: &contracts::NotificationPage, full: bool) -> String {
    if full {
        return json_text!(page);
    }
    json_text!(NotificationSnapshot {
        items: &page.items,
        cursor: page.cursor,
        open: page.open,
        warning: page.warning,
        critical: page.critical
    })
}

fn notifications_tool(hub: HubClient) -> ToolRoute<()> {
    let schema = schema_for_input::<NotificationArgs>().expect("hub_notifications has a static schema");
    ToolRoute::new(
        Tool::new("hub_notifications", "Open notification counts and rows: severity, title, source, dedupe key and open state.", schema),
        move |Parameters(args): Parameters<NotificationArgs>| {
            let hub = hub.clone();
            async move {
                match hub.notifications(None, 0, args.all).await {
                    Ok(page) => render(notification_text(&page, args.full)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

/// An agent or procedure raises one row. `source` stays server-side (`agent`):
/// a caller that could name a producer source would fake and then resolve it.
fn notify_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_notify",
            "Raise a notification for the operator. `dedupe_key` is its stable identity: the same key and text again touches nothing, changed text replaces the row. No tool acknowledges or snoozes.",
            schema(
                json!({
                    "dedupe_key": { "type": "string", "description": "Stable identity, e.g. `agent:nightly:atlas`." },
                    "severity": { "type": "string", "enum": ["info", "warning", "critical"] },
                    "title": { "type": "string" },
                    "body": { "type": "string" },
                }),
                &["dedupe_key", "severity", "title"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let Some(dedupe_key) = args.get("dedupe_key").and_then(Value::as_str) else {
                    return failed("dedupe_key is required and must be a string");
                };
                let Some(severity) = args.get("severity").and_then(Value::as_str).and_then(Severity::parse) else {
                    return failed("severity must be one of info, warning or critical");
                };
                let Some(title) = args.get("title").and_then(Value::as_str) else {
                    return failed("title is required and must be a string");
                };
                let input = RaiseNotificationIn {
                    source: None,
                    dedupe_key: dedupe_key.to_owned(),
                    severity,
                    title: title.to_owned(),
                    body: args.get("body").and_then(Value::as_str).unwrap_or_default().to_owned(),
                    subject_type: None,
                    subject_id: None,
                    url: None,
                };
                match hub.raise_notification(&input).await {
                    Ok(notification) => render(json_text!(notification)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

/// The daily summary is a notification keyed `summary:<day>`: a re-run of the
/// same day replaces its body, and only a changed body is announced again.
fn summary_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_post_summary",
            "Write the day's summary as one notification, keyed `summary:<day>`. Re-posting the same day replaces its body; only a changed one is announced again.",
            schema(
                json!({
                    "day": { "type": "string", "description": "The day the summary covers, `YYYY-MM-DD` in Europe/Berlin." },
                    "body": { "type": "string", "description": "At most 25 lines of plain text." },
                    "severity": { "type": "string", "enum": ["info", "warning", "critical"], "default": "info" },
                }),
                &["day", "body"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let Some(day) = args.get("day").and_then(Value::as_str) else {
                    return failed("day is required and must be a string");
                };
                let Some(body) = args.get("body").and_then(Value::as_str) else {
                    return failed("body is required and must be a string");
                };
                let severity = match args.get("severity").and_then(Value::as_str) {
                    None => Severity::Info,
                    Some(raw) => match Severity::parse(raw) {
                        Some(severity) => severity,
                        None => return failed("severity must be one of info, warning or critical"),
                    },
                };
                let input = match summary_input(day, body, severity) {
                    Ok(input) => input,
                    Err(error) => return failed(error),
                };
                match hub.raise_notification(&input).await {
                    Ok(notification) => render(json_text!(notification)),
                    Err(error) => failed(error.to_string()),
                }
            }
        },
    )
}

/// The `hub_post_summary` request for one day. `day` becomes part of a dedupe
/// key, so it is shape-checked here and a bad one never reaches the API.
pub fn summary_input(day: &str, body: &str, severity: Severity) -> Result<RaiseNotificationIn, String> {
    let bytes = day.as_bytes();
    // Ten bytes with dashes in place, then a real calendar date: `2026-13-01`
    // and `2026-11-15x` must not name a summary row.
    let shaped = bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-';
    if !shaped || chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_err() {
        return Err(format!("day must be a calendar date `YYYY-MM-DD`, got {day:?}"));
    }
    Ok(RaiseNotificationIn {
        source: Some("summary".into()),
        dedupe_key: format!("summary:{day}"),
        severity,
        title: format!("Daily summary {day}"),
        body: body.to_owned(),
        subject_type: None,
        subject_id: None,
        url: None,
    })
}

pub(crate) fn render(text: String) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(text)])
}

pub(crate) fn failed(message: impl Into<String>) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(message.into())])
}

pub(crate) fn schema(properties: Value, required: &[&str]) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    map.insert("type".into(), json!("object"));
    map.insert("properties".into(), properties);
    map.insert("required".into(), json!(required));
    map.insert("additionalProperties".into(), json!(false));
    map
}

fn required_uuid<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    let value = args.get(key).and_then(Value::as_str).ok_or_else(|| format!("{key} is required and must be a string"))?;
    uuid_text(value, key)
}

/// Ids travel as path segments; anything but a UUID could change the request
/// path.
fn uuid_text<'a>(value: &'a str, key: &str) -> Result<&'a str, String> {
    let bytes = value.as_bytes();
    let dashed: [usize; 4] = [8, 13, 18, 23];
    let shaped = bytes.len() == 36
        && bytes.iter().enumerate().all(|(i, byte)| if dashed.contains(&i) { *byte == b'-' } else { byte.is_ascii_hexdigit() });
    if shaped { Ok(value) } else { Err(format!("{key} must be a UUID")) }
}

fn provider_quota_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_provider_quota",
            "Quota windows, pool capacity, past windows, and drain forecasts for one model provider.",
            schema(
                json!({
                    "provider_id": {"type": "string", "description": "Model provider id (e.g. claude, antigravity, openai, opencode-go)."},
                    "account_id": {"type": "string", "description": "Optional account id to drill down into."},
                    "range_hours": {"type": "integer", "description": "Optional lookback range in hours (default 48)."}
                }),
                &["provider_id"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let provider_id = args.get("provider_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
                if provider_id.is_empty() || !provider_id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')) {
                    return failed("invalid provider_id");
                }
                let q = contracts::providers::QuotaQuery {
                    account_id: args.get("account_id").and_then(Value::as_str).map(String::from),
                    range_hours: args.get("range_hours").and_then(Value::as_u64).map(|v| v as u32),
                    ..Default::default()
                };
                match hub.provider_quota(&provider_id, &q).await {
                    Ok(report) => render(json_text!(report)),
                    Err(e) => failed(e.to_string()),
                }
            }
        },
    )
}

fn provider_operation_tool(hub: HubClient) -> ToolRoute<()> {
    mail_tool(
        hub,
        Tool::new(
            "hub_provider_operation",
            "Read the status and receipt of a provider operation. Requires an Operator or Collector token.",
            schema(json!({"op_id": {"type": "string", "format": "uuid"}}), &["op_id"]),
        ),
        |hub, args| async move {
            let op_id =
                args.get("op_id").and_then(Value::as_str).and_then(|id| uuid::Uuid::parse_str(id).ok()).ok_or("op_id must be a UUID")?;
            hub.provider_operation(op_id).await.map(|operation| json_text!(operation)).map_err(|error| error.to_string())
        },
    )
}

fn provider_select_account_tool(hub: HubClient) -> ToolRoute<()> {
    ToolRoute::new(
        Tool::new(
            "hub_provider_select_account",
            "Select an active account for a model provider (capability-gated; may queue an attended switch).",
            schema(
                json!({
                    "provider_id": {"type": "string", "description": "Model provider id."},
                    "account_id": {"type": "string", "description": "Account id to select."},
                    "host": {"type": "string", "description": "Optional target host."},
                    "unix_user": {"type": "string", "description": "Optional target Unix user."},
                    "persistent_scope": {"type": "string", "description": "Optional persistent scope: fleet, host, or user."}
                }),
                &["provider_id", "account_id"],
            ),
        ),
        move |Parameters(args): Parameters<Value>| {
            let hub = hub.clone();
            async move {
                let provider_id = args.get("provider_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
                let account_id = args.get("account_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
                if provider_id.is_empty() || account_id.is_empty() {
                    return failed("provider_id and account_id are required");
                }
                let host = args.get("host").and_then(Value::as_str).map(String::from);
                let unix_user = args.get("unix_user").and_then(Value::as_str).map(String::from);
                let persistent_scope = args.get("persistent_scope").and_then(Value::as_str).map(String::from);
                let command = if let Some(scope) = persistent_scope {
                    contracts::providers::ProviderCommand::Account(contracts::providers::AccountCommand::SelectPersistentAccount {
                        account_id: account_id.clone(),
                        scope,
                        target: host.clone().or_else(|| unix_user.clone()),
                    })
                } else {
                    contracts::providers::ProviderCommand::Account(contracts::providers::AccountCommand::SelectLocalAccount {
                        account_id: account_id.clone(),
                        host: host.clone(),
                        unix_user: unix_user.clone(),
                    })
                };
                let body = contracts::providers::SubmitOperationIn {
                    idempotency_key: format!("mcp-select-{provider_id}-{}", uuid::Uuid::new_v4()),
                    expected_revision: None,
                    target_account_id: Some(account_id),
                    target_host: host,
                    target_user: unix_user,
                    target_router_id: None,
                    command,
                };
                match hub.submit_provider_operation(&provider_id, &body).await {
                    Ok(op) => render(json_text!(op)),
                    Err(e) => failed(e.to_string()),
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context() -> ClientContext {
        ClientContext { hub: HubClient::new("http://127.0.0.1:9", "test-token"), config: json!({}) }
    }

    #[tokio::test]
    async fn registers_the_generic_hub_tools_once() {
        let routes = routes(&context());
        let actual: Vec<(&str, Effect)> = routes.iter().map(|(effect, route)| (route.name(), *effect)).collect();
        assert_eq!(
            actual,
            [
                ("hub_status", Effect::Read),
                ("hub_canon_review", Effect::Read),
                ("hub_canon_comment", Effect::Write),
                ("hub_individual_pass_status", Effect::Read),
                ("hub_projects", Effect::Read),
                ("hub_secrets", Effect::Read),
                ("hub_today", Effect::Read),
                ("hub_content", Effect::Read),
                ("hub_relationships", Effect::Read),
                ("hub_intents", Effect::Read),
                ("hub_postiz_integrations", Effect::Read),
                ("hub_postiz_posts", Effect::Read),
                ("hub_postiz_find_slot", Effect::Read),
                ("hub_renewals", Effect::Read),
                ("hub_opportunities", Effect::Read),
                ("hub_opportunity", Effect::Read),
                ("hub_notifications", Effect::Read),
                ("hub_create_brief", Effect::Write),
                ("hub_draft_reply", Effect::Write),
                ("hub_assistant_draft_reply", Effect::Write),
                ("hub_ingest_opportunity", Effect::Write),
                ("hub_decide_opportunity", Effect::Write),
                ("hub_notify", Effect::Write),
                ("hub_post_summary", Effect::Write),
                ("hub_providers", Effect::Read),
                ("hub_provider_quota", Effect::Read),
                ("hub_provider_operation", Effect::Read),
                ("hub_activity_overview", Effect::Read),
                ("hub_provider_select_account", Effect::Write),
                ("hub_mail_accounts", Effect::Read),
                ("hub_mail_bi_overview", Effect::Read),
                ("hub_mail_bi_digests", Effect::Read),
                ("hub_calendar_sources", Effect::Read),
                ("hub_mail_sync", Effect::Write),
                ("hub_calendar_sync", Effect::Write),
                ("hub_mail_search", Effect::Read),
                ("hub_mail_message", Effect::Read),
                ("hub_mail_triage", Effect::Write),
                ("hub_calendar_agenda", Effect::Read),
                ("hub_mail_bi_generate_digest", Effect::Write),
                ("hub_intel_signals", Effect::Read),
                ("hub_intel_signal", Effect::Read),
                ("hub_intel_sources", Effect::Read),
                ("hub_intel_ingest", Effect::Write),
                ("hub_intel_list", Effect::Read),
                ("hub_intel_decide", Effect::Write),
                ("hub_intel_clear", Effect::Write),
                ("hub_intel_promote_from_mail", Effect::Write),
            ]
        );
        let mut names: Vec<&str> = actual.iter().map(|(name, _)| *name).collect();
        let total = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), total, "every tool name is registered exactly once");
        for (_, route) in &routes {
            assert!(route.attr.description.is_some(), "{} has no description", route.name());
        }
    }

    #[test]
    fn notification_summary_preserves_counts_and_distinguishes_closed_rows() {
        let page: contracts::NotificationPage = serde_json::from_value(json!({
            "items": [{
                "id": uuid::Uuid::nil(), "seq": 7, "source": "fleet", "dedupe_key": "fleet:offline",
                "severity": "warning", "title": "Offline", "body": "Details\nand next steps", "open": false,
                "created_at": "2026-12-01T00:00:00Z", "updated_at": "2026-12-02T00:00:00Z"
            }],
            "cursor": 8, "open": 4, "warning": 2, "critical": 1
        }))
        .unwrap();
        let args: NotificationArgs = serde_json::from_value(json!({"all": true})).unwrap();
        let compact: Value = serde_json::from_str(&notification_text(&page, args.full)).unwrap();
        assert_eq!(
            compact,
            json!({
                "items": [{"source": "fleet", "dedupe_key": "fleet:offline", "severity": "warning", "title": "Offline", "open": false}],
                "cursor": 8, "open": 4, "warning": 2, "critical": 1
            })
        );
        let full: NotificationArgs = serde_json::from_value(json!({"full": true})).unwrap();
        assert!(!full.all);
        assert_eq!(notification_text(&page, full.full), serde_json::to_string(&page).unwrap());
    }

    fn today_row(id: u128, at: Option<&str>) -> TodayItem {
        TodayItem {
            detail: Some(format!("details for row {id}\nsecond line")),
            kind: "operation".into(),
            title: "Repeated failure".into(),
            subject_type: "job".into(),
            subject_id: uuid::Uuid::from_u128(id),
            status: "failed".into(),
            at: at.map(|stamp| stamp.parse().unwrap()),
        }
    }

    fn today_fixture() -> Today {
        let row = |base| vec![today_row(base, None), today_row(base + 1, None)];
        Today {
            pending_reviews: row(100),
            active_production: row(200),
            due_releases: row(300),
            failed_operations: vec![
                today_row(3, None),
                TodayItem { kind: "delivery".into(), ..today_row(4, None) },
                today_row(5, Some("2026-12-03T00:00:00Z")),
                today_row(6, Some("2026-12-01T00:00:00Z")),
                today_row(7, Some("2026-12-03T00:00:00Z")),
                TodayItem { title: "Other failure".into(), ..today_row(8, None) },
                TodayItem { subject_type: "run".into(), ..today_row(9, None) },
                TodayItem { status: "timed_out".into(), ..today_row(10, None) },
                TodayItem { status: "timed_out".into(), ..today_row(11, None) },
            ],
            overdue_interactions: row(400),
            opportunities: row(500),
            renewals: row(600),
            intelligence: row(700),
        }
    }

    fn project_today(today: &Today, arguments: Value) -> String {
        let args = serde_json::from_value(arguments).unwrap();
        serde_json::to_string(&TodayProjection { today, args: &args }).unwrap()
    }

    #[test]
    fn today_compacts_repeated_failures_only() {
        let today = today_fixture();
        let text = project_today(&today, json!({}));
        let actual: Value = serde_json::from_str(&text).unwrap();
        assert!(!text.contains('\n'));

        let mut expected = json!(today);
        let mut repeated = json!(today.failed_operations[2]);
        repeated["count"] = json!(4);
        repeated["oldest_at"] = json!("2026-12-01T00:00:00Z");
        let mut undated = json!(today.failed_operations[7]);
        undated["count"] = json!(2);
        expected["failed_operations"] =
            json!([repeated, today.failed_operations[1], today.failed_operations[5], today.failed_operations[6], undated,]);
        assert_eq!(actual, expected);
    }

    #[test]
    fn today_full_returns_raw_rows() {
        let today = today_fixture();
        assert_eq!(project_today(&today, json!({"full": true})), serde_json::to_string(&today).unwrap());
    }

    #[test]
    fn today_filters_sections_in_either_mode_and_empty_means_all() {
        let today = today_fixture();
        for full in [false, true] {
            let all = project_today(&today, json!({"full": full}));
            assert_eq!(project_today(&today, json!({"full": full, "sections": []})), all);

            let filtered = project_today(&today, json!({"full": full, "sections": ["pending_reviews", "failed_operations"]}));
            let actual: Value = serde_json::from_str(&filtered).unwrap();
            let all: Value = serde_json::from_str(&all).unwrap();
            assert_eq!(
                actual,
                json!({
                    "pending_reviews": all["pending_reviews"],
                    "failed_operations": all["failed_operations"],
                })
            );
        }
    }

    #[test]
    fn today_args_reject_unknown_fields_and_sections() {
        assert!(serde_json::from_str::<TodayArgs>(r#"{"unknown":true}"#).is_err());
        assert!(serde_json::from_str::<TodayArgs>(r#"{"sections":["unknown"]}"#).is_err());
    }

    #[test]
    fn uuid_path_segments_reject_path_metacharacters() {
        assert!(uuid_text("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "id").is_ok());
        assert!(uuid_text("../../status", "id").is_err());
        assert!(uuid_text("3f2504e0-4f89-11d3-9a0c-0305e82c330", "id").is_err());
    }

    #[test]
    fn summary_days_are_calendar_dates_and_name_their_row() {
        let input = summary_input("2026-11-15", "headline\nFleet: nothing", Severity::Warning).unwrap();
        assert_eq!(input.source.as_deref(), Some("summary"));
        assert_eq!(input.dedupe_key, "summary:2026-11-15");
        assert_eq!(input.title, "Daily summary 2026-11-15");
        assert_eq!(input.severity, Severity::Warning);

        for bad in ["2026-13-01", "2026-11-15x", "2026-02-30", "26-11-15", "2026-1-15", ""] {
            assert!(summary_input(bad, "body", Severity::Info).is_err(), "{bad:?} must not be a summary day");
        }
    }
}
