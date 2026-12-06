//! Postiz Publisher adapter.
//!
//! Postiz is **not deployed** in this fleet; this adapter is built from the
//! public API docs (https://docs.postiz.com/public-api, fetched 2026-11-09) and
//! is marked "built, not contract-verified" in docs/capabilities.md.
//!
//! Contract points used:
//! * `POST {base}/posts` with `type: "now"` publishes immediately. The hub never
//!   schedules inside Postiz: delayed delivery belongs to the hub's own timer.
//! * `POST {base}/upload` (multipart field `file`) returns `{id, path}` for
//!   media referenced by a post's `image` array.
//! * `GET {base}/posts?startDate&endDate` reconciles recorded post IDs. With no
//!   recorded ID, an ambiguous submit still needs operator resolution.
//! * There is no reply endpoint; replies/threads are separate posts in a group,
//!   so `reply` and `lookup_reply` are `Unsupported`.
//!
//! `Authorization` carries the API key verbatim (Postiz's documented scheme,
//! not a bearer token).

use async_trait::async_trait;
use chrono::{DateTime, Duration, NaiveDateTime, SecondsFormat, Utc};
use domain::ports::{
    LookupRead, LookupRequest, MediaBlob, PortError, PortResult, PostizDataSource, ProviderPost, ProviderState, PublishRequest, Publisher,
    RemotePostizIntegration, RemotePostizPost, ReplyRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;

use super::{read_json, transport_error, trim_base};

/// Postiz connection settings. `Debug` is manual so the API key cannot leak.
#[derive(Clone)]
pub struct PostizConfig {
    /// Public API base, e.g. `https://api.postiz.com/public/v1` or a
    /// self-hosted `https://host/api/public/v1`.
    pub base_url: String,
    /// Postiz API key (`Authorization: <key>`).
    pub api_key: String,
}

impl PostizConfig {
    pub fn new(base_url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self { base_url: trim_base(&base_url.into()), api_key: api_key.into() }
    }
}

impl std::fmt::Debug for PostizConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostizConfig").field("base_url", &self.base_url).field("api_key", &"<redacted>").finish()
    }
}

pub struct PostizClient {
    http: reqwest::Client,
    config: PostizConfig,
}

#[derive(Debug, Clone)]
pub struct PostizMediaStatus {
    pub id: String,
    pub status: String,
    pub raw: Value,
}

impl PostizClient {
    pub fn new(http: reqwest::Client, config: PostizConfig) -> Self {
        Self { http, config }
    }

    fn auth(&self, rb: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        rb.header(reqwest::header::AUTHORIZATION, &self.config.api_key)
    }

    async fn get_json(&self, req: reqwest::RequestBuilder) -> PortResult<Value> {
        let response = self.auth(req).send().await.map_err(|e| transport_error(e, false))?;
        read_json(response, false, false).await
    }

    fn resource_url(&self, path: &str, id: &str, suffix: Option<&str>) -> PortResult<reqwest::Url> {
        if id.is_empty() || id.trim() != id || id == "." || id.contains(['/', '\\', '?', '#']) || id.contains("..") {
            return Err(PortError::Rejected { status: 400, message: "invalid Postiz resource ID".into() });
        }
        let mut url =
            reqwest::Url::parse(&format!("{}/{path}", self.config.base_url)).map_err(|e| PortError::Unreachable(e.to_string()))?;
        {
            let mut segments = url.path_segments_mut().map_err(|_| PortError::Unreachable("invalid Postiz base URL".into()))?;
            segments.push(id);
            if let Some(suffix) = suffix {
                segments.push(suffix);
            }
        }
        Ok(url)
    }

    pub async fn list_integrations(&self) -> PortResult<Vec<RemotePostizIntegration>> {
        let value = self.get_json(self.http.get(format!("{}/integrations", self.config.base_url))).await?;
        value
            .as_array()
            .ok_or_else(|| malformed("integrations array"))?
            .iter()
            .map(|raw| {
                let id = string_field(raw, "id").ok_or_else(|| malformed("integration id"))?;
                let identifier = string_field(raw, "identifier").ok_or_else(|| malformed("integration identifier"))?;
                Ok(RemotePostizIntegration {
                    id: id.into(),
                    identifier: identifier.into(),
                    name: string_field(raw, "name").unwrap_or(id).into(),
                    profile: string_field(raw, "profile").map(str::to_owned),
                    picture: string_field(raw, "picture").map(str::to_owned),
                    disabled: raw.get("disabled").and_then(Value::as_bool).unwrap_or_default(),
                    raw: raw.clone(),
                })
            })
            .collect()
    }

    pub async fn list_posts(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> PortResult<Vec<RemotePostizPost>> {
        let request = self.http.get(format!("{}/posts", self.config.base_url)).timeout(std::time::Duration::from_secs(10)).query(&[
            ("startDate", start.to_rfc3339_opts(SecondsFormat::Millis, true)),
            ("endDate", end.to_rfc3339_opts(SecondsFormat::Millis, true)),
        ]);
        let value = self.get_json(request).await?;
        value
            .as_array()
            .or_else(|| value.get("posts").and_then(Value::as_array))
            .ok_or_else(|| malformed("posts array"))?
            .iter()
            .map(|raw| {
                let integration_id = raw
                    .get("integration")
                    .and_then(|i| string_field(i, "id"))
                    .or_else(|| string_field(raw, "integrationId"))
                    .ok_or_else(|| malformed("post integration ID"))?;
                Ok(RemotePostizPost {
                    post_id: string_field(raw, "id").ok_or_else(|| malformed("post ID"))?.into(),
                    integration_id: integration_id.into(),
                    state: string_field(raw, "state").ok_or_else(|| malformed("post state"))?.into(),
                    publish_date: date_field(raw, "publishDate")?,
                    release_url: ["releaseURL", "releaseUrl", "release_url"]
                        .into_iter()
                        .find_map(|name| string_field(raw, name))
                        .map(str::to_owned),
                    content_preview: preview(string_field(raw, "content").unwrap_or_default()),
                    raw: raw.clone(),
                })
            })
            .collect()
    }

    pub async fn find_slot(&self, integration_id: &str) -> PortResult<DateTime<Utc>> {
        let url = self.resource_url("find-slot", integration_id, None)?;
        slot_date_field(&self.get_json(self.http.get(url)).await?, "date")
    }

    pub async fn media_status(&self, media_id: &str) -> PortResult<PostizMediaStatus> {
        let url = self.resource_url("media", media_id, Some("status"))?;
        let raw = self.get_json(self.http.get(url)).await?;
        if !raw.is_object() {
            return Err(malformed("media status object"));
        }
        Ok(PostizMediaStatus {
            id: string_field(&raw, "id").unwrap_or(media_id).into(),
            status: string_field(&raw, "status").unwrap_or("unknown").into(),
            raw,
        })
    }

    /// Upload one blob and return the entry used in a Postiz post's `image` array.
    pub async fn upload(&self, blob: &MediaBlob) -> PortResult<Value> {
        if private_marker(&blob.alt_text) {
            return Err(privacy_error());
        }
        let filename = format!("{}.{}", blob.sha256, extension_for(&blob.mime));
        let part = reqwest::multipart::Part::bytes(blob.bytes.clone())
            .file_name(filename)
            .mime_str(&blob.mime)
            .map_err(|_| PortError::Rejected { status: 422, message: "invalid Postiz media MIME type".into() })?;
        let form = reqwest::multipart::Form::new().part("file", part).text("adjust", "false");
        let resp = self
            .auth(self.http.post(format!("{}/upload", self.config.base_url)))
            .multipart(form)
            .send()
            .await
            .map_err(|e| transport_error(e, true))?;
        let value = read_json(resp, false, true).await?;
        let path =
            value.get("path").and_then(Value::as_str).ok_or_else(|| PortError::Ambiguous("postiz upload response has no path".into()))?;
        let id = value.get("id").and_then(Value::as_str).unwrap_or(&blob.sha256);
        let mut entry = json!({ "id": id, "path": path });
        if !blob.alt_text.trim().is_empty() {
            entry["alt"] = json!(blob.alt_text.trim());
        }
        Ok(entry)
    }
}

fn string_field<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value.get(field).and_then(Value::as_str)
}

fn date_field(value: &Value, field: &str) -> PortResult<DateTime<Utc>> {
    string_field(value, field).and_then(|date| date.parse().ok()).ok_or_else(|| malformed(field))
}

fn slot_date_field(value: &Value, field: &str) -> PortResult<DateTime<Utc>> {
    let date = string_field(value, field).ok_or_else(|| malformed(field))?;
    date.parse()
        .or_else(|_| NaiveDateTime::parse_from_str(date, "%Y-%m-%dT%H:%M:%S%.f").map(|utc| utc.and_utc()))
        .map_err(|_| malformed(field))
}

fn malformed(field: &str) -> PortError {
    PortError::Ambiguous(format!("invalid or missing Postiz response field: {field}"))
}

fn preview(content: &str) -> String {
    let content = content.trim();
    if content.starts_with('<') && content.contains('>') {
        return mail_parser::decoders::html::html_to_text(content).trim().chars().take(240).collect();
    }
    content.chars().take(240).collect()
}

fn extension_for(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        "video/quicktime" => "mov",
        "audio/mpeg" => "mp3",
        "audio/wav" => "wav",
        _ => "bin",
    }
}

fn private_marker(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("beloda") || lower.contains("tartanoglu")
}

fn private_settings(value: &Value) -> bool {
    match value {
        Value::String(text) => private_marker(text),
        Value::Array(values) => values.iter().any(private_settings),
        Value::Object(values) => values.iter().any(|(key, value)| private_marker(key) || private_settings(value)),
        _ => false,
    }
}

fn privacy_error() -> PortError {
    PortError::Rejected { status: 422, message: "outbound Postiz payload blocked by incognito privacy guard".into() }
}

fn guard(req: &PublishRequest) -> PortResult<()> {
    if private_marker(&req.text) || req.media.iter().any(|m| private_marker(&m.alt_text)) || private_settings(&req.platform_settings) {
        return Err(privacy_error());
    }
    if req.reply_to.is_some() {
        return Err(PortError::Unsupported("postiz has no reply endpoint; reply_to cannot be honoured".into()));
    }
    Ok(())
}

/// The immediate-post payload. `date` is required by the API even for
/// `type: "now"`, so it carries the hub's submit time.
fn post_body(req: &PublishRequest, images: Vec<Value>, now: DateTime<Utc>) -> PortResult<Value> {
    guard(req)?;
    Ok(json!({
        "type": "now",
        "date": now.to_rfc3339_opts(SecondsFormat::Millis, true),
        "shortLink": false,
        "tags": [],
        "posts": [{
            "integration": { "id": req.account_id },
            "value": [{ "content": req.text, "image": images }],
            "settings": req.platform_settings,
        }],
    }))
}

fn provider_post(value: &Value) -> PortResult<ProviderPost> {
    let provider_id =
        value.get("postId").and_then(Value::as_str).ok_or_else(|| PortError::Ambiguous("postiz create response has no postId".into()))?;
    Ok(ProviderPost {
        provider_id: provider_id.to_string(),
        // The transport accepted the immediate post; confirmation on the
        // platform arrives later through Postiz, not in this response.
        state: ProviderState::Accepted,
        url: None,
        raw: value.clone(),
    })
}

impl PostizClient {
    pub async fn create_post(&self, req: &PublishRequest) -> PortResult<ProviderPost> {
        guard(req)?;
        let mut images = Vec::with_capacity(req.media.len());
        for blob in &req.media {
            images.push(self.upload(blob).await?);
        }
        let body = post_body(req, images, Utc::now())?;
        let resp = self
            .auth(self.http.post(format!("{}/posts", self.config.base_url)))
            .json(&body)
            .send()
            .await
            .map_err(|e| transport_error(e, true))?;
        let value = read_json(resp, false, true).await?;
        let first = value
            .as_array()
            .and_then(|posts| posts.first())
            .ok_or_else(|| PortError::Ambiguous("postiz create response was empty".into()))?;
        provider_post(first)
    }
}

fn lookup_requires_post_id() -> PortError {
    PortError::Unsupported("postiz lookup requires a recorded postId; reconcile ambiguous submits manually".into())
}

fn post_priority(post: &RemotePostizPost) -> (bool, DateTime<Utc>) {
    (post.state.eq_ignore_ascii_case("PUBLISHED"), post.publish_date)
}

fn reconciled_post(post: &RemotePostizPost) -> PortResult<ProviderPost> {
    let state = match post.state.to_ascii_uppercase().as_str() {
        "PUBLISHED" => ProviderState::Published,
        "ERROR" | "FAILED" => ProviderState::OutcomeUnknown,
        "QUEUE" | "DRAFT" | "PENDING" => ProviderState::Accepted,
        _ => return Err(PortError::Ambiguous(format!("unrecognized postiz post state: {}", post.state))),
    };
    Ok(ProviderPost { provider_id: post.post_id.clone(), state, url: post.release_url.clone(), raw: post.raw.clone() })
}

fn batch_lookup_windows(reqs: &[LookupRequest], now: DateTime<Utc>) -> Vec<(DateTime<Utc>, DateTime<Utc>, Vec<usize>)> {
    let mut items: Vec<(usize, DateTime<Utc>, DateTime<Utc>)> = reqs
        .iter()
        .enumerate()
        .filter(|(_, r)| r.provider_post_id.is_some())
        .map(|(idx, r)| {
            let anchor = r.submitted_at.unwrap_or(now);
            (idx, anchor - Duration::hours(24), anchor.max(now) + Duration::hours(48))
        })
        .collect();
    items.sort_by_key(|&(_, start, end)| (start, end));
    let mut batches: Vec<(DateTime<Utc>, DateTime<Utc>, Vec<usize>)> = Vec::new();
    for (idx, start, end) in items {
        if let Some((b_start, b_end, indices)) = batches.last_mut() {
            let merged_start = (*b_start).min(start);
            let merged_end = (*b_end).max(end);
            if merged_end - merged_start <= Duration::days(180) {
                *b_start = merged_start;
                *b_end = merged_end;
                indices.push(idx);
                continue;
            }
        }
        batches.push((start, end, vec![idx]));
    }
    batches
}

#[async_trait]
impl Publisher for PostizClient {
    async fn submit(&self, req: &PublishRequest) -> PortResult<ProviderPost> {
        self.create_post(req).await
    }

    async fn lookup(&self, _account_id: &str, _idempotency_key: &str) -> PortResult<Option<ProviderPost>> {
        Err(lookup_requires_post_id())
    }

    async fn lookup_post(&self, req: &LookupRequest) -> PortResult<Option<ProviderPost>> {
        let Some(id) = &req.provider_post_id else { return Err(lookup_requires_post_id()) };
        let now = Utc::now();
        let anchor = req.submitted_at.unwrap_or(now);
        let start = anchor - Duration::hours(24);
        let end = now.max(anchor) + Duration::hours(48);
        self.list_posts(start, end)
            .await?
            .iter()
            .filter(|p| &p.post_id == id)
            .max_by_key(|p| post_priority(p))
            .map(reconciled_post)
            .transpose()
    }

    fn lookup_reads<'a>(&'a self, requests: &'a [LookupRequest]) -> Vec<LookupRead<'a>> {
        let windows = batch_lookup_windows(requests, Utc::now());
        let mut reads = Vec::with_capacity(windows.len() + 1);
        for (start, end, indices) in windows {
            let ids: Vec<_> = indices.iter().map(|&i| requests[i].provider_post_id.as_deref().expect("window contains post IDs")).collect();
            reads.push(LookupRead {
                indices,
                fetch: Box::pin(async move {
                    match self.list_posts(start, end).await {
                        Ok(posts) => {
                            let mut by_id = HashMap::<&str, &RemotePostizPost>::new();
                            for post in &posts {
                                let best = by_id.entry(&post.post_id).or_insert(post);
                                if post_priority(post) >= post_priority(best) {
                                    *best = post;
                                }
                            }
                            ids.into_iter().map(|id| by_id.get(id).map(|p| reconciled_post(p)).transpose()).collect()
                        }
                        Err(error) => vec![Err(error); ids.len()],
                    }
                }),
            });
        }
        let no_id: Vec<_> = requests.iter().enumerate().filter_map(|(i, r)| r.provider_post_id.is_none().then_some(i)).collect();
        if !no_id.is_empty() {
            let count = no_id.len();
            reads.push(LookupRead { indices: no_id, fetch: Box::pin(async move { vec![Err(lookup_requires_post_id()); count] }) });
        }
        reads
    }

    async fn reply(&self, _req: &ReplyRequest) -> PortResult<ProviderPost> {
        Err(PortError::Unsupported(
            "postiz public API has no reply endpoint; model threads as grouped posts when the contract is verified".into(),
        ))
    }

    async fn lookup_reply(&self, _account_id: &str, _idempotency_key: &str) -> PortResult<Option<ProviderPost>> {
        Err(PortError::Unsupported("postiz public API has no reply lookup endpoint".into()))
    }
}

#[async_trait]
impl PostizDataSource for PostizClient {
    async fn list_integrations(&self) -> PortResult<Vec<RemotePostizIntegration>> {
        self.list_integrations().await
    }

    async fn list_posts(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> PortResult<Vec<RemotePostizPost>> {
        self.list_posts(start, end).await
    }

    async fn find_slot(&self, integration_id: &str) -> PortResult<DateTime<Utc>> {
        self.find_slot(integration_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::{OriginalUri, Query};
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn config() -> PostizConfig {
        PostizConfig::new("https://api.postiz.com/public/v1/", "postiz-secret-key")
    }

    fn request() -> PublishRequest {
        PublishRequest {
            account_id: "integration-1".into(),
            platform: "x".into(),
            idempotency_key: "idem-1".into(),
            text: "hello".into(),
            media: vec![],
            platform_settings: json!({ "__type": "x", "who_can_reply_post": "everyone" }),
            reply_to: None,
        }
    }

    #[test]
    fn debug_redacts_the_api_key() {
        let dbg = format!("{:?}", config());
        assert!(!dbg.contains("postiz-secret-key"), "secret leaked: {dbg}");
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn immediate_posts_are_never_scheduled() {
        let body = post_body(&request(), vec![json!({"id": "m1", "path": "https://uploads/x.png"})], Utc::now()).unwrap();
        assert_eq!(body["type"], "now");
        assert!(body["date"].as_str().unwrap().contains('T'));
        assert_eq!(body["posts"][0]["integration"]["id"], "integration-1");
        assert_eq!(body["posts"][0]["value"][0]["content"], "hello");
        assert_eq!(body["posts"][0]["value"][0]["image"][0]["path"], "https://uploads/x.png");
        assert_eq!(body["posts"][0]["settings"]["__type"], "x");
    }

    #[test]
    fn reply_to_is_rejected_before_any_request() {
        let mut req = request();
        req.reply_to = Some("post-1".into());
        assert!(matches!(post_body(&req, vec![], Utc::now()), Err(PortError::Unsupported(_))));
    }

    #[test]
    fn response_maps_to_an_accepted_provider_post() {
        let post = provider_post(&json!({"postId": "post-123", "integration": "integration-1"})).unwrap();
        assert_eq!(post.provider_id, "post-123");
        assert_eq!(post.state, ProviderState::Accepted);
        assert!(post.url.is_none());
    }

    #[test]
    fn slot_dates_accept_offsets_and_naive_utc() {
        for (input, expected) in [
            ("2026-03-01T04:05:06Z", "2026-03-01T04:05:06Z"),
            ("2026-12-10T10:00:00", "2026-12-10T10:00:00Z"),
            ("2026-12-10T10:00:00.250", "2026-12-10T10:00:00.250Z"),
        ] {
            assert_eq!(slot_date_field(&json!({"date": input}), "date").unwrap(), expected.parse::<DateTime<Utc>>().unwrap());
        }
    }

    async fn serve(routes: Router) -> (PostizClient, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/public/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().nest("/public/v1", routes)).await.unwrap();
        });
        (PostizClient::new(reqwest::Client::new(), PostizConfig::new(base, "postiz-secret-key")), server)
    }

    #[tokio::test]
    async fn reads_integrations_slots_and_media_status() {
        let (client, server) = serve(
            Router::new()
                .route(
                    "/integrations",
                    get(|headers: HeaderMap| async move {
                        assert_eq!(headers["authorization"], "postiz-secret-key");
                        Json(json!([{"id":"one","identifier":"x","name":null,"disabled":null,"profile":null,"picture":null}]))
                    }),
                )
                .route(
                    "/find-slot/{id}",
                    get(|OriginalUri(uri): OriginalUri| async move {
                        assert_eq!(uri.path(), "/public/v1/find-slot/channel%20one%25");
                        Json(json!({"date":"2026-03-01T04:05:06Z"}))
                    }),
                )
                .route("/media/m1/status", get(|| async { Json(json!({"status":"processing"})) })),
        )
        .await;
        let integration = client.list_integrations().await.unwrap().pop().unwrap();
        assert_eq!((integration.id.as_str(), integration.name.as_str(), integration.identifier.as_str()), ("one", "one", "x"));
        assert!(!integration.disabled);
        assert!(integration.profile.is_none() && integration.picture.is_none());
        assert_eq!(client.find_slot("channel one%").await.unwrap(), "2026-03-01T04:05:06Z".parse::<DateTime<Utc>>().unwrap());
        let media = client.media_status("m1").await.unwrap();
        assert_eq!((media.id.as_str(), media.status.as_str()), ("m1", "processing"));
        assert_eq!(media.raw, json!({"status":"processing"}));
        for id in ["a/b", "a?b", "a#b", "a..b", ".", ""] {
            assert!(matches!(client.find_slot(id).await, Err(PortError::Rejected { status: 400, .. })));
            assert!(matches!(client.media_status(id).await, Err(PortError::Rejected { status: 400, .. })));
        }
        server.abort();
    }

    #[tokio::test]
    async fn lists_both_post_shapes_and_reconciles_by_recorded_id() {
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = calls.clone();
        let at = "2026-03-01T00:00:00.000Z";
        let end = "2026-03-02T00:00:00.000Z";
        let (client, server) = serve(Router::new().route("/posts", get(move |Query(query): Query<HashMap<String, String>>| {
            let n = requests.fetch_add(1, Ordering::SeqCst);
            async move {
                let expected_start = if n < 2 { at } else { "2026-02-28T00:00:00.000Z" };
                assert_eq!(query["startDate"], expected_start);
                if n < 2 {
                    assert_eq!(query["endDate"], end);
                } else {
                    assert!(query["endDate"].parse::<DateTime<Utc>>().unwrap() > Utc::now() + Duration::hours(47));
                }
                let posts = json!([
                    {"id":"p","integration":{"id":"one"},"state":"PUBLISHED","publishDate":at,"releaseURL":"https://post.test/p","content":format!("<p>{}</p>", "💬".repeat(250))},
                    {"id":"q","integrationId":"one","state":"QUEUE","publishDate":at},
                    {"id":"d","integrationId":"one","state":"DRAFT","publishDate":at},
                    {"id":"f","integrationId":"one","state":"ERROR","publishDate":at},
                    {"id":"u","integrationId":"one","state":"unfamiliar","publishDate":at}
                ]);
                Json(if n == 0 { json!({"posts":posts}) } else { posts })
            }
        }))).await;
        let start = at.parse().unwrap();
        for _ in 0..2 {
            let posts = client.list_posts(start, end.parse().unwrap()).await.unwrap();
            assert_eq!(posts.len(), 5);
            assert_eq!(posts[0].content_preview, "💬".repeat(240));
            assert_eq!(posts[1].integration_id, "one");
        }
        let mut req =
            LookupRequest { account_id: "one".into(), idempotency_key: "key".into(), provider_post_id: None, submitted_at: Some(start) };
        assert!(matches!(client.lookup_post(&req).await, Err(PortError::Unsupported(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        for (id, state, url) in [
            ("p", ProviderState::Published, Some("https://post.test/p")),
            ("q", ProviderState::Accepted, None),
            ("d", ProviderState::Accepted, None),
            ("f", ProviderState::OutcomeUnknown, None),
        ] {
            req.provider_post_id = Some(id.into());
            let post = client.lookup_post(&req).await.unwrap().unwrap();
            assert_eq!((post.provider_id.as_str(), post.state, post.url.as_deref()), (id, state, url));
        }
        req.provider_post_id = Some("missing".into());
        assert!(client.lookup_post(&req).await.unwrap().is_none());
        req.provider_post_id = Some("u".into());
        assert!(matches!(client.lookup_post(&req).await, Err(PortError::Ambiguous(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 8);
        server.abort();
    }

    #[tokio::test]
    async fn batch_lookup_prefers_published_then_latest_and_never_queries_without_ids() {
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = calls.clone();
        let now = Utc::now();
        let older = now - Duration::hours(1);
        let earliest = now - Duration::hours(3);
        let (client, server) = serve(Router::new().route(
            "/posts",
            get(move |Query(query): Query<HashMap<String, String>>| {
                requests.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert_eq!(query["startDate"], (earliest - Duration::hours(24)).to_rfc3339_opts(SecondsFormat::Millis, true));
                    Json(json!({"posts": [
                        {"id":"p","integrationId":"one","state":"PUBLISHED","publishDate":older,"releaseURL":"https://post.test/p"},
                        {"id":"p","integrationId":"one","state":"QUEUE","publishDate":now},
                        {"id":"q","integrationId":"one","state":"FAILED","publishDate":now},
                        {"id":"q","integrationId":"one","state":"DRAFT","publishDate":older}
                    ]}))
                }
            }),
        ))
        .await;
        let request = |id: Option<&str>, submitted_at| LookupRequest {
            account_id: "one".into(),
            idempotency_key: "key".into(),
            provider_post_id: id.map(str::to_owned),
            submitted_at,
        };
        let without_id = request(None, None);
        let LookupRead { fetch, .. } = client.lookup_reads(std::slice::from_ref(&without_id)).remove(0);
        assert!(matches!(fetch.await.as_slice(), [Err(PortError::Unsupported(_))]));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let requests = [request(Some("p"), Some(now)), without_id, request(Some("q"), Some(earliest))];
        let mut outcomes = Vec::new();
        for read in client.lookup_reads(&requests) {
            outcomes.extend(read.indices.into_iter().zip(read.fetch.await));
        }
        outcomes.sort_by_key(|(index, _)| *index);
        let batch: Vec<_> = outcomes.into_iter().map(|(_, outcome)| outcome).collect();
        assert!(matches!(batch.as_slice(), [
            Ok(Some(p)), Err(PortError::Unsupported(_)), Ok(Some(q))
        ] if p.state == ProviderState::Published && p.url.as_deref() == Some("https://post.test/p") && q.state == ProviderState::OutcomeUnknown));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn submits_image_and_video_alt_text_and_blocks_private_payloads_before_http() {
        let calls = Arc::new(AtomicUsize::new(0));
        let uploads = calls.clone();
        let creates = calls.clone();
        let (client, server) = serve(
            Router::new()
                .route(
                    "/upload",
                    post(move |headers: HeaderMap, body: Bytes| {
                        uploads.fetch_add(1, Ordering::SeqCst);
                        async move {
                            assert_eq!(headers["authorization"], "postiz-secret-key");
                            assert!(headers["content-type"].to_str().unwrap().starts_with("multipart/form-data; boundary="));
                            let wire = String::from_utf8_lossy(&body);
                            assert!(wire.contains("name=\"file\"") && wire.contains("name=\"adjust\"\r\n\r\nfalse"));
                            assert!(wire.contains("asset-bytes"));
                            let extension = if wire.contains("Content-Type: image/png") {
                                "png"
                            } else {
                                assert!(wire.contains("Content-Type: video/mp4"));
                                "mp4"
                            };
                            assert!(wire.contains(&format!("filename=\"digest.{extension}\"")));
                            Json(json!({"id":extension,"path":format!("/uploads/test.{extension}")}))
                        }
                    }),
                )
                .route(
                    "/posts",
                    post(move |Json(body): Json<Value>| {
                        creates.fetch_add(1, Ordering::SeqCst);
                        async move {
                            assert_eq!(body["type"], "now");
                            assert_eq!(
                                body["posts"][0]["value"][0]["image"],
                                json!([
                                    {"id":"png","path":"/uploads/test.png","alt":"Still"},
                                    {"id":"mp4","path":"/uploads/test.mp4","alt":"Motion"}
                                ])
                            );
                            Json(json!([{"postId":"post-123"}]))
                        }
                    }),
                ),
        )
        .await;
        let mut clean = request();
        clean.media = [("image/png", "  Still "), ("video/mp4", "Motion")]
            .into_iter()
            .map(|(mime, alt)| MediaBlob {
                sha256: "digest".into(),
                mime: mime.into(),
                alt_text: alt.into(),
                bytes: b"asset-bytes".to_vec(),
            })
            .collect();
        assert_eq!(client.upload(&clean.media[0]).await.unwrap()["alt"], "Still");
        assert_eq!(client.submit(&clean).await.unwrap().provider_id, "post-123");
        for n in 0..4 {
            let mut dirty = clean.clone();
            match n {
                0 => dirty.text = "has BeLoDa in it".into(),
                1 => dirty.media[1].alt_text = "TaRtAnOgLu".into(),
                2 => dirty.platform_settings = json!({"nested":[{"bElOdA-key":true}]}),
                _ => dirty.platform_settings = json!({"nested":[{"key":"TaRtAnOgLu"}]}),
            }
            for err in [post_body(&dirty, vec![], Utc::now()).unwrap_err(), client.submit(&dirty).await.unwrap_err()] {
                assert!(matches!(err, PortError::Rejected { status: 422, message }
                    if message == "outbound Postiz payload blocked by incognito privacy guard"));
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4, "blocked requests never reach Postiz");
        server.abort();
    }

    #[test]
    fn batch_lookup_windows_keeps_recent_receipts_grouped_when_one_is_old() {
        let now = "2026-12-01T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let reqs = vec![
            LookupRequest {
                account_id: "one".into(),
                idempotency_key: "k1".into(),
                provider_post_id: Some("old".into()),
                submitted_at: Some(now - Duration::days(181)),
            },
            LookupRequest {
                account_id: "one".into(),
                idempotency_key: "k2".into(),
                provider_post_id: Some("recent-a".into()),
                submitted_at: Some(now - Duration::hours(2)),
            },
            LookupRequest { account_id: "one".into(), idempotency_key: "k3".into(), provider_post_id: None, submitted_at: Some(now) },
            LookupRequest {
                account_id: "one".into(),
                idempotency_key: "k4".into(),
                provider_post_id: Some("recent-b".into()),
                submitted_at: Some(now),
            },
        ];
        let batches = batch_lookup_windows(&reqs, now);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].2, vec![0]);
        assert_eq!(batches[1].2, vec![1, 3]);
    }
}
