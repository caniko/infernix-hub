use super::*;
use async_trait::async_trait;
use domain::ports::{ModelProvider, ProviderDispatch, ProviderFacets, ProviderReconciliation};
use reqwest::{Method, header::HeaderValue};
use serde_json::json;
use std::collections::BTreeMap;

const ROUTING_REVISION_HEADER: &str = "x-routing-revision";
const EXPECTED_REVISION_HEADER: &str = "x-expected-revision";

enum PreferredResolution {
    Resolved(String),
    ForeignFamily,
    Unresolvable,
}

fn row_matches_family(family: &str, raw: &Value) -> bool {
    let declared_provider = str_field(&raw["provider"]).or_else(|| str_field(&raw["type"]));
    if let Some(provider) = declared_provider {
        if provider.eq_ignore_ascii_case(family) {
            return true;
        }
        // A313 + R46.9: match canonical lane aliases (e.g. `openai` -> `codex`, `anthropic` ->
        // `claude`, and child lanes -> `opencode`), while never letting umbrella `"opencode"`
        // match a single-lane child family like `opencode-go`.
        return !provider.eq_ignore_ascii_case("opencode")
            && canonical_routing_lane(provider).is_some_and(|l| lane_belongs_to_provider(family, l));
    }
    // R45.13: lane-only rows (no declared provider/type) belong symmetrically to every family
    // covering that canonical lane, so a single-lane sibling (e.g. Codex) resolves the same
    // lane-only preference OpenCode resolves instead of emitting a router-wide invalidation.
    wire_lane(raw).is_some_and(|lane| lane_belongs_to_provider(family, lane))
}

fn row_lane_conflicts_with_family(family: &str, raw: &Value) -> bool {
    if explicit_lane_present(raw) {
        let Some(lane) = wire_lane(raw) else {
            return true;
        };
        if !lane_belongs_to_provider(family, lane) {
            return true;
        }
        // A313: an explicit non-null lane that disagrees with a row's own non-umbrella declared
        // provider lane (e.g. `{provider: "codex", lane: "opencode-go"}`) is contradictory.
        if let Some(declared) = str_field(&raw["provider"]).or_else(|| str_field(&raw["type"]))
            && !declared.eq_ignore_ascii_case("opencode")
            && let Some(declared_lane) = canonical_routing_lane(declared)
            && declared_lane != lane
        {
            return true;
        }
        false
    } else {
        wire_lane(raw).is_some_and(|lane| !lane_belongs_to_provider(family, lane))
    }
}

fn routing_revision(response: &Response) -> Option<i64> {
    response
        .headers()
        .get(ROUTING_REVISION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<i64>().ok())
        .filter(|&rev| rev >= 0)
}

fn with_revision(mut value: Value, revision: Option<i64>) -> Value {
    if let (Some(rev), Some(obj)) = (revision, value.as_object_mut()) {
        obj.insert("revision".into(), json!(rev));
    }
    value
}

/// An authenticated, per-family view of a Spillway/CLIProxyAPI management instance.
///
/// A bare URL selects Spillway's v8 API. Pass a URL ending in `/v0/management`
/// to select the reduced legacy surface. The management key is never used on `/v1`.
pub struct SpillwayProxyProvider {
    descriptor: ProviderDescriptor,
    base: Url,
    management_token_file: PathBuf,
    http: Client,
    v8: bool,
    sibling_providers: BTreeMap<String, String>,
    discovered: tokio::sync::RwLock<Vec<DiscoveredModel>>,
}

impl SpillwayProxyProvider {
    pub fn new(
        id: &str,
        label: &str,
        family: &str,
        router_id: &str,
        management_url: &str,
        management_token_file: impl Into<PathBuf>,
    ) -> PortResult<Self> {
        use ProviderCapability::*;
        let mut base = base_url(management_url)?;
        let v8 = !base.path().trim_end_matches('/').ends_with("/v0/management");
        if v8 && !base.path().trim_end_matches('/').ends_with("/v8/management") {
            base = endpoint(&base, "/v8/management");
        }
        let mut descriptor = descriptor(id, label, family, AdapterMode::Live);
        descriptor.router_id = Some(router_id.into());
        descriptor.capabilities.extend([
            SetEnabled,
            SetPriority,
            SetNote,
            RemoveLogin,
            DiscoverModels,
            ReadProxyStatus,
            ReadProxyLogs,
            SetRoutePolicy,
        ]);
        if v8 {
            descriptor.capabilities.extend([SetWeight, SetCapacity, RenewLogin, SetPoolOverride, MoveConversation]);
            if matches!(family, "opencode" | "claude" | "antigravity") {
                descriptor.capabilities.insert(ClearLaneOverride);
            }
            if matches!(family, "claude" | "codex" | "antigravity" | "opencode") {
                descriptor.capabilities.insert(ConfigureRollingStarter);
            }
            if matches!(family, "claude" | "antigravity") {
                descriptor.capabilities.insert(TriggerRollingStart);
            }
            if matches!(family, "claude" | "codex") {
                descriptor.evidence_kinds.insert(EvidenceKind::ResetGrants);
                descriptor.capabilities.extend([RefreshQuota, RefreshGrants, ClaimResetGrant, StartRollingWindow]);
            }
            if config_family(family).is_some() {
                descriptor.capabilities.extend([ManageKeyGroups, ToggleKey, SetGroupEnabled, ConfigureModels, SetModelAliases]);
                if family == "claude" {
                    descriptor.capabilities.insert(SetRequestIdentity);
                }
            }
        } else {
            descriptor.evidence_kinds.remove(&EvidenceKind::QuotaWindows);
        }
        Ok(Self {
            descriptor,
            base,
            management_token_file: management_token_file.into(),
            http: http_client()?,
            v8,
            sibling_providers: BTreeMap::new(),
            discovered: Default::default(),
        })
    }

    /// Register a sibling provider `(provider_id -> family)` sharing the same router so qualified
    /// preferences such as `<sibling_provider_id>:<account_id>` resolve against the configured
    /// sibling provider map rather than comparing the provider ID as a raw family name (A175).
    pub fn with_sibling_provider(mut self, provider_id: impl Into<String>, family: impl Into<String>) -> Self {
        let pid = provider_id.into();
        if pid != self.descriptor.id {
            self.sibling_providers.insert(pid, family.into());
        }
        self
    }

    pub fn with_sibling_providers(mut self, siblings: BTreeMap<String, String>) -> Self {
        for (pid, family) in siblings {
            if pid != self.descriptor.id {
                self.sibling_providers.insert(pid, family);
            }
        }
        self
    }

    fn credential_path(&self) -> &'static str {
        if self.v8 { "/credentials" } else { "/auth-files" }
    }

    async fn token(&self) -> PortResult<String> {
        secret_file(&self.management_token_file).await.map_err(PortError::Unreachable)
    }

    fn url(&self, path: &str) -> Url {
        endpoint(&self.base, path)
    }

    async fn get(&self, token: &str, url: Url) -> PortResult<Value> {
        let response = request(self.http.get(url).bearer_auth(token), "proxy management read", false, Duration::from_secs(10)).await?;
        json_body(response, "proxy management read").await
    }

    async fn v8_config_with_revision(&self, token: &str, path: &str) -> PortResult<Option<(Value, Option<i64>)>> {
        if !self.v8 {
            return Ok(None);
        }
        match request(self.http.get(self.url(path)).bearer_auth(token), "proxy management read", false, Duration::from_secs(10)).await {
            Ok(response) => {
                let rev = routing_revision(&response);
                let value = json_body(response, "proxy management read").await?;
                if value.is_object() {
                    Ok(Some((value, rev)))
                } else {
                    Err(PortError::Unreachable("proxy management read: expected a configuration object".into()))
                }
            }
            Err(PortError::Rejected { status: 404 | 405 | 501, .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn send(&self, token: &str, method: Method, url: Url, body: Option<&Value>, etag: Option<HeaderValue>) -> PortResult<Response> {
        self.send_expected(token, method, url, body, etag, None).await
    }

    async fn ensure_revision_guard(&self, token: &str, expected: i64) -> PortResult<()> {
        if !self.v8 {
            return Err(PortError::Unsupported("legacy proxy does not support guarded routing writes".into()));
        }
        let probe_rev = match request(
            self.http.get(self.url("/routing/policy")).bearer_auth(token),
            "proxy management read",
            false,
            Duration::from_secs(10),
        )
        .await
        {
            Ok(response) => routing_revision(&response),
            Err(PortError::Rejected { status: 404 | 405 | 501, .. }) => {
                let response =
                    request(self.http.get(self.url("/config")).bearer_auth(token), "proxy config read", false, Duration::from_secs(10))
                        .await?;
                routing_revision(&response)
            }
            Err(error) => return Err(error),
        };
        let Some(current) = probe_rev else {
            return Err(PortError::Unsupported("upstream proxy does not expose a routing revision for guarded writes".into()));
        };
        if current != expected {
            return Err(rejected(409, "stale routing configuration revision"));
        }
        Ok(())
    }

    async fn send_expected(
        &self,
        token: &str,
        method: Method,
        url: Url,
        body: Option<&Value>,
        etag: Option<HeaderValue>,
        expected_revision: Option<i64>,
    ) -> PortResult<Response> {
        let mut req = self.http.request(method, url).bearer_auth(token);
        if let Some(body) = body {
            req = req.json(body);
        }
        if let Some(etag) = etag {
            req = req.header(reqwest::header::IF_MATCH, etag);
        }
        if let Some(expected) = expected_revision {
            req = req.header(EXPECTED_REVISION_HEADER, expected.to_string());
        }
        request(req, "proxy management update", true, Duration::from_secs(70)).await
    }

    async fn update(&self, token: &str, method: Method, path: &str, body: Value) -> PortResult<Response> {
        self.send(token, method, self.url(path), Some(&body), None).await
    }

    fn matches_family(&self, raw: &Value) -> bool {
        row_matches_family(&self.descriptor.family, raw)
    }

    fn row_lane_conflicts_with_family(&self, raw: &Value) -> bool {
        row_lane_conflicts_with_family(&self.descriptor.family, raw)
    }

    async fn inventory(&self, token: &str) -> PortResult<Value> {
        let body = self.get(token, self.url(self.credential_path())).await?;
        if !body["files"].is_array() {
            return Err(PortError::Unreachable("proxy management read: missing auth-file list".into()));
        }
        Ok(body)
    }

    async fn quota_with_revision(&self, token: &str) -> PortResult<(Value, Option<i64>)> {
        let response =
            request(self.http.get(self.url("/usage/windows")).bearer_auth(token), "proxy management read", false, Duration::from_secs(10))
                .await?;
        let rev = routing_revision(&response);
        let body = json_body(response, "proxy management read").await?;
        if !body["credentials"].is_array() {
            return Err(PortError::Unreachable("proxy management read: missing quota credential list".into()));
        }
        Ok((body, rev))
    }

    async fn quota(&self, token: &str) -> PortResult<Value> {
        Ok(self.quota_with_revision(token).await?.0)
    }

    async fn quota_account_rows_with_lane(
        &self,
        token: &str,
        hub_id: &str,
    ) -> PortResult<(Vec<Value>, Option<String>, Option<&'static str>)> {
        let wire_id = hub_id
            .strip_prefix(&self.descriptor.id)
            .and_then(|suffix| suffix.strip_prefix(':'))
            .filter(|s| !s.is_empty())
            .ok_or(PortError::NotFound)?;
        let (usage_res, files_res) = tokio::join!(self.quota(token), self.inventory(token));
        let usage = usage_res?;
        let files = match files_res {
            Ok(files) => Some(files),
            Err(err) if is_unsupported_route(&err) => None,
            Err(err) => return Err(err),
        };
        let matching_usage: Vec<&Value> =
            rows(&usage["credentials"]).iter().filter(|row| self.matches_family(row) && row_canonical_id(row) == Some(wire_id)).collect();
        if matching_usage.is_empty() {
            return Err(PortError::NotFound);
        }
        if matching_usage.iter().any(|row| self.row_lane_conflicts_with_family(row)) {
            return Err(rejected(400, "account lane does not belong to provider"));
        }
        // R46.10 + R47.9: allow multiple consistent `/usage/windows` rows for the same canonical
        // account (e.g. compatible umbrella `"opencode"` + child `"codex"` pair) just like
        // `collect()`, rejecting any conflicting switchability, auth_index, or preferred state.
        validate_usage_rows_for_id(&matching_usage)?;
        let Some((_, resolved_auth, lane)) = self.resolve_family_account(wire_id, Some(&usage), files.as_ref()) else {
            return Err(rejected(409, "ambiguous or conflicting account identity"));
        };
        if let Some(idx) = resolved_auth.as_deref()
            && auth_index_collides_with_other_row(wire_id, idx, Some(&usage), files.as_ref())
        {
            return Err(rejected(409, "ambiguous or conflicting account identity"));
        }
        Ok((matching_usage.into_iter().cloned().collect(), resolved_auth, lane))
    }

    async fn quota_account_with_lane(&self, token: &str, hub_id: &str) -> PortResult<(Value, Option<String>, Option<&'static str>)> {
        let (rows, resolved_auth, lane) = self.quota_account_rows_with_lane(token, hub_id).await?;
        let chosen =
            rows.iter().find(|row| row["reset_credits"].is_object() || row["reset_credits"].is_array()).unwrap_or(&rows[0]).clone();
        Ok((chosen, resolved_auth, lane))
    }

    async fn quota_account(&self, token: &str, hub_id: &str) -> PortResult<(Value, Option<String>)> {
        let (row, resolved_auth, _) = self.quota_account_with_lane(token, hub_id).await?;
        Ok((row, resolved_auth))
    }

    fn account_id(&self, id: &str) -> String {
        format!("{}:{id}", self.descriptor.id)
    }

    fn resolve_family_account(
        &self,
        candidate: &str,
        usage: Option<&Value>,
        files: Option<&Value>,
    ) -> Option<(String, Option<String>, Option<&'static str>)> {
        if candidate.is_empty() {
            return None;
        }
        let all_rows = || {
            usage
                .into_iter()
                .flat_map(|usage| rows(&usage["credentials"]).iter())
                .chain(files.into_iter().flat_map(|files| rows(&files["files"]).iter()))
        };
        let mut keys: BTreeSet<&str> = [candidate].into_iter().collect();
        let mut canonical_ids = BTreeSet::new();
        let mut auth_indices = BTreeSet::new();
        let mut explicit_named_lanes = BTreeSet::new();
        let mut inferred_lanes = BTreeSet::new();
        let mut declared_child_lanes = BTreeSet::new();
        let mut explicit_null_lane = false;
        // Bidirectional closure across both endpoints so canonical ID, wire auth_index, and
        // routing lane (including explicit `"lane": null` clears) are verified consistently with
        // collection (A84, A85, A89, A111, A314).
        loop {
            let prev_key_count = keys.len();
            for row in all_rows() {
                if !keys.iter().any(|key| row_matches_candidate(row, key)) {
                    continue;
                }
                if !self.matches_family(row) || self.row_lane_conflicts_with_family(row) {
                    return None;
                }
                let id = row_canonical_id(row)?;
                canonical_ids.insert(id);
                keys.insert(id);
                if let Some(idx) = str_field(&row["auth_index"]) {
                    auth_indices.insert(idx);
                    keys.insert(idx);
                }
                if let Some(declared) = str_field(&row["provider"]).or_else(|| str_field(&row["type"]))
                    && !declared.eq_ignore_ascii_case("opencode")
                    && let Some(declared_lane) = canonical_routing_lane(declared)
                {
                    declared_child_lanes.insert(declared_lane);
                }
                if row.get("lane").is_some_and(Value::is_null) {
                    explicit_null_lane = true;
                } else if explicit_lane_present(row) {
                    let lane = wire_lane(row)?;
                    explicit_named_lanes.insert(lane);
                } else if let Some(lane) = wire_lane(row) {
                    inferred_lanes.insert(lane);
                }
                if canonical_ids.len() > 1
                    || auth_indices.len() > 1
                    || declared_child_lanes.len() > 1
                    || explicit_named_lanes.len() > 1
                    || (explicit_null_lane && !explicit_named_lanes.is_empty())
                    || (!explicit_null_lane && explicit_named_lanes.union(&inferred_lanes).count() > 1)
                {
                    return None;
                }
            }
            if keys.len() == prev_key_count {
                break;
            }
        }
        if canonical_ids.len() != 1
            || auth_indices.len() > 1
            || declared_child_lanes.len() > 1
            || explicit_named_lanes.len() > 1
            || (explicit_null_lane && !explicit_named_lanes.is_empty())
            || (!explicit_null_lane && explicit_named_lanes.union(&inferred_lanes).count() > 1)
        {
            return None;
        }
        let id = canonical_ids.into_iter().next()?;
        let auth = auth_indices.into_iter().next().map(str::to_owned);
        let lane =
            if explicit_null_lane { None } else { explicit_named_lanes.into_iter().next().or_else(|| inferred_lanes.into_iter().next()) };
        Some((self.account_id(id), auth, lane))
    }

    fn resolve_preferred_account_id(&self, preferred: &str, usage: Option<&Value>, files: Option<&Value>) -> Option<String> {
        match self.resolve_preferred_account_status(preferred, usage, files) {
            PreferredResolution::Resolved(hub_id) => Some(hub_id),
            PreferredResolution::ForeignFamily | PreferredResolution::Unresolvable => None,
        }
    }

    fn resolve_foreign_canonical_id(
        &self,
        candidate: &str,
        configured_sibling_family: Option<&str>,
        usage: Option<&Value>,
        files: Option<&Value>,
    ) -> Option<String> {
        if candidate.is_empty() {
            return None;
        }
        let all_rows = || {
            usage
                .into_iter()
                .flat_map(|usage| rows(&usage["credentials"]).iter())
                .chain(files.into_iter().flat_map(|files| rows(&files["files"]).iter()))
        };
        let mut keys: BTreeSet<&str> = [candidate].into_iter().collect();
        let mut canonical_ids = BTreeSet::new();
        let mut auth_indices = BTreeSet::new();
        let mut explicit_named_lanes = BTreeSet::new();
        let mut inferred_lanes = BTreeSet::new();
        let mut declared_child_lanes = BTreeSet::new();
        let mut explicit_null_lane = false;
        let mut providers = BTreeSet::new();
        let foreign_providers_consistent = |provs: &BTreeSet<String>| -> bool {
            if provs.is_empty() {
                return false;
            }
            if provs.len() == 1 {
                return true;
            }
            // A313/A314: OpenCode is the umbrella family covering `codex` and `opencode-go`, so
            // rows declaring `"opencode"` plus at most one child lane (e.g. `{"opencode","codex"}`)
            // represent one valid foreign OpenCode identity rather than an unresolvable conflict.
            let mut child_lanes = BTreeSet::new();
            for p in provs {
                if p == "opencode" {
                    continue;
                }
                match canonical_routing_lane(p) {
                    Some(l) if lane_belongs_to_provider("opencode", l) => {
                        child_lanes.insert(l);
                    }
                    _ => return false,
                }
            }
            child_lanes.len() <= 1
        };
        loop {
            let prev_key_count = keys.len();
            for row in all_rows() {
                if !keys.iter().any(|key| row_matches_candidate(row, key)) {
                    continue;
                }
                let id = row_canonical_id(row)?;
                if explicit_lane_present(row) && wire_lane(row).is_none() {
                    return None;
                }
                if let Some(declared) = str_field(&row["provider"]).or_else(|| str_field(&row["type"]))
                    && !declared.eq_ignore_ascii_case("opencode")
                    && let Some(declared_lane) = canonical_routing_lane(declared)
                {
                    declared_child_lanes.insert(declared_lane);
                }
                if let Some(exp_family) = configured_sibling_family {
                    // A186 + R44.9: configured sibling provider ID takes precedence over overlapping
                    // family membership (e.g. `my-codex:<id>` observed by OpenCode), while still
                    // tracking `declared_child_lanes` so contradictory child-provider rows reject.
                    if !row_matches_family(exp_family, row) || row_lane_conflicts_with_family(exp_family, row) {
                        return None;
                    }
                    providers.insert(exp_family.to_ascii_lowercase());
                } else {
                    if self.matches_family(row) {
                        return None;
                    }
                    let foreign_key = if let Some(declared_provider) = str_field(&row["provider"]).or_else(|| str_field(&row["type"])) {
                        let declared_lower = declared_provider.to_ascii_lowercase();
                        if row_lane_conflicts_with_family(&declared_lower, row) {
                            return None;
                        }
                        // R47.8: canonicalize foreign provider aliases (e.g. `anthropic` -> `claude`,
                        // `openai` -> `codex`) so lane-only + declared-alias rows agree as one family.
                        if declared_lower == "opencode" {
                            declared_lower
                        } else {
                            canonical_routing_lane(&declared_lower).map(str::to_owned).unwrap_or(declared_lower)
                        }
                    } else {
                        let lane = wire_lane(row)?;
                        // R44.10: valid lane-only rows (e.g. `{id:"X", lane:"codex"}` owned by
                        // OpenCode) belong to a foreign family when `lane` does not belong to us.
                        if lane_belongs_to_provider(&self.descriptor.family, lane) || row_lane_conflicts_with_family(lane, row) {
                            return None;
                        }
                        lane.to_owned()
                    };
                    providers.insert(foreign_key);
                }
                canonical_ids.insert(id);
                keys.insert(id);
                if let Some(idx) = str_field(&row["auth_index"]) {
                    auth_indices.insert(idx);
                    keys.insert(idx);
                }
                if row.get("lane").is_some_and(Value::is_null) {
                    explicit_null_lane = true;
                } else if explicit_lane_present(row) {
                    let lane = wire_lane(row)?;
                    explicit_named_lanes.insert(lane);
                } else if let Some(lane) = wire_lane(row) {
                    inferred_lanes.insert(lane);
                }
                if canonical_ids.len() > 1
                    || auth_indices.len() > 1
                    || declared_child_lanes.len() > 1
                    || explicit_named_lanes.len() > 1
                    || (explicit_null_lane && !explicit_named_lanes.is_empty())
                    || (!explicit_null_lane && explicit_named_lanes.union(&inferred_lanes).count() > 1)
                    || !foreign_providers_consistent(&providers)
                {
                    return None;
                }
            }
            if keys.len() == prev_key_count {
                break;
            }
        }
        if canonical_ids.len() == 1
            && auth_indices.len() <= 1
            && declared_child_lanes.len() <= 1
            && explicit_named_lanes.len() <= 1
            && !(explicit_null_lane && !explicit_named_lanes.is_empty())
            && (explicit_null_lane || explicit_named_lanes.union(&inferred_lanes).count() <= 1)
            && foreign_providers_consistent(&providers)
        {
            canonical_ids.into_iter().next().map(str::to_owned)
        } else {
            None
        }
    }

    fn resolve_foreign_candidate(
        &self,
        candidate: &str,
        configured_sibling_family: Option<&str>,
        usage: Option<&Value>,
        files: Option<&Value>,
    ) -> PreferredResolution {
        match self.resolve_foreign_canonical_id(candidate, configured_sibling_family, usage, files) {
            Some(_) => PreferredResolution::ForeignFamily,
            None => PreferredResolution::Unresolvable,
        }
    }

    fn resolve_preferred_account_status(&self, preferred: &str, usage: Option<&Value>, files: Option<&Value>) -> PreferredResolution {
        // A165 + A175 + A186 + R47.5: for qualified `<provider_id>:<account_id>` selectors, resolve
        // the provider ID FIRST, and also accept native proxy 4-part `hub_id_for(host, user)`
        // selectors (`<family_or_provider>:<host>:<user>:<wire_id>`):
        // - Own provider ID -> validate strictly against our family (trying literal `rest` first,
        //   then native 4-part `<wire_id>` suffix).
        // - Configured sibling provider ID -> validate strictly against that sibling's family and
        //   lane (even when families overlap, e.g. OpenCode + Codex), returning ForeignFamily.
        // - Native 4-part `<family>:<host>:<user>:<wire_id>` when `<family>` is our own family or a
        //   known foreign family -> resolve `<wire_id>` against that family without inferring
        //   2-part `<family>:<id>` prefixes when the sibling map is empty (preserving A175/A186).
        let native_four_part = split_native_hub_id(preferred);
        if let Some((prefix, rest)) = preferred.split_once(':') {
            if let Some((fam, _)) = native_four_part {
                // R48.6 + R52.6 + R53.7 + R54.6: 4-part host-qualified selectors
                // (`<family>:<host>:<user>:<id>`) resolve ONLY by exact full-selector match against
                // `hub_id` / `auth_index` / `enrollment` / `id` (matching native `Pool::find`),
                // never by suffix-guessing `<id>` across mismatched hosts!
                if prefix == self.descriptor.id {
                    if any_row_matches_candidate_outside_family(preferred, &self.descriptor.family, usage, files) {
                        return PreferredResolution::Unresolvable;
                    }
                    return match self.resolve_family_account(preferred, usage, files).map(|(h, _, _)| h) {
                        Some(hub_id) => PreferredResolution::Resolved(hub_id),
                        None => PreferredResolution::Unresolvable,
                    };
                }
                if !prefix.is_empty()
                    && !rest.is_empty()
                    && let Some(sibling_family) = self.sibling_providers.get(prefix)
                {
                    if any_row_matches_candidate_outside_family(preferred, sibling_family, usage, files) {
                        return PreferredResolution::Unresolvable;
                    }
                    return match self.resolve_foreign_canonical_id(preferred, Some(sibling_family.as_str()), usage, files) {
                        Some(_) => PreferredResolution::ForeignFamily,
                        None => PreferredResolution::Unresolvable,
                    };
                }
                let fam_lower = fam.to_ascii_lowercase();
                if fam_lower == self.descriptor.family.to_ascii_lowercase() {
                    if any_row_matches_candidate_outside_family(preferred, &self.descriptor.family, usage, files) {
                        return PreferredResolution::Unresolvable;
                    }
                    return match self.resolve_family_account(preferred, usage, files).map(|(h, _, _)| h) {
                        Some(hub_id) => PreferredResolution::Resolved(hub_id),
                        None => PreferredResolution::Unresolvable,
                    };
                }
                if matches!(fam_lower.as_str(), "claude" | "codex" | "antigravity" | "opencode" | "opencode-go") {
                    if any_row_matches_candidate_outside_family(preferred, &fam_lower, usage, files) {
                        return PreferredResolution::Unresolvable;
                    }
                    if let Some((hub_id, _, _)) = self.resolve_family_account(preferred, usage, files) {
                        return PreferredResolution::Resolved(hub_id);
                    }
                    return match self.resolve_foreign_canonical_id(preferred, Some(fam_lower.as_str()), usage, files) {
                        Some(_) => PreferredResolution::ForeignFamily,
                        None => PreferredResolution::Unresolvable,
                    };
                }
                return match self.resolve_family_account(preferred, usage, files).map(|(h, _, _)| h) {
                    Some(hub_id) => PreferredResolution::Resolved(hub_id),
                    None => PreferredResolution::Unresolvable,
                };
            }
            if prefix == self.descriptor.id {
                if rest.is_empty() {
                    return PreferredResolution::Unresolvable;
                }
                return match self.resolve_family_account(rest, usage, files).map(|(h, _, _)| h) {
                    Some(hub_id) => PreferredResolution::Resolved(hub_id),
                    None => PreferredResolution::Unresolvable,
                };
            }
            if !prefix.is_empty()
                && !rest.is_empty()
                && let Some(sibling_family) = self.sibling_providers.get(prefix)
            {
                return self.resolve_foreign_candidate(rest, Some(sibling_family.as_str()), usage, files);
            }
            if let Some((hub_id, _, _)) = self.resolve_family_account(preferred, usage, files) {
                return PreferredResolution::Resolved(hub_id);
            }
            return PreferredResolution::Unresolvable;
        }
        if let Some((hub_id, _, _)) = self.resolve_family_account(preferred, usage, files) {
            return PreferredResolution::Resolved(hub_id);
        }
        self.resolve_foreign_candidate(preferred, None, usage, files)
    }

    async fn resolve_account_selector(&self, token: &str, hub_id: &str) -> PortResult<(String, String, bool)> {
        let wire_id = hub_id
            .strip_prefix(&self.descriptor.id)
            .and_then(|suffix| suffix.strip_prefix(':'))
            .filter(|s| !s.is_empty())
            .ok_or(PortError::NotFound)?;
        let files = self.inventory(token).await?;
        let matching: Vec<&Value> =
            rows(&files["files"]).iter().filter(|row| self.matches_family(row) && row_canonical_id(row) == Some(wire_id)).collect();
        if matching.is_empty() {
            return Err(PortError::NotFound);
        }
        if matching.len() != 1 {
            return Err(rejected(409, "ambiguous or conflicting account identity"));
        }
        let Some((resolved_hub_id, _, _)) = self.resolve_family_account(wire_id, None, Some(&files)) else {
            return Err(rejected(409, "ambiguous or conflicting account identity"));
        };
        if resolved_hub_id != hub_id {
            return Err(PortError::NotFound);
        }
        let name = str_field(&matching[0]["name"]).ok_or(PortError::NotFound)?.to_owned();
        let shared_file = rows(&files["files"]).iter().filter(|row| str_field(&row["name"]) == Some(name.as_str())).count() > 1;
        Ok((wire_id.to_owned(), name, shared_file))
    }

    async fn config(&self, token: &str) -> PortResult<(Value, HeaderValue, Option<i64>)> {
        let response =
            request(self.http.get(self.url("/config")).bearer_auth(token), "proxy config read", false, Duration::from_secs(10)).await?;
        let rev = routing_revision(&response);
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .filter(|etag| etag.as_bytes().starts_with(b"\"") && etag.as_bytes().len() > 2 && etag.as_bytes().ends_with(b"\""))
            .cloned()
            .ok_or_else(|| PortError::Unsupported("proxy config writes require an upstream ETag".into()))?;
        let config = json_body(response, "proxy config read").await?;
        if !config.is_object() {
            return Err(PortError::Unreachable("proxy config read: missing configuration object".into()));
        }
        Ok((config, etag, rev))
    }

    async fn submit_command(&self, intent: &ProviderIntent, command: ProviderCommand) -> PortResult<ProviderDispatch> {
        // A149: reject router-bound intents before sending any upstream HTTP request if the
        // adapter targets a different router instance.
        if let Some(expected_router) = intent.target_router_id.as_deref()
            && self.descriptor.router_id.as_deref() != Some(expected_router)
        {
            return Err(rejected(409, "stale routing configuration target router"));
        }
        let token = self.token().await?;
        match command {
            ProviderCommand::Quota(command) => self.submit_quota(&token, intent, command).await,
            ProviderCommand::Account(command) => self.submit_account(&token, command).await,
            ProviderCommand::Credential(CredentialCommand::RemoveLogin { account_id }) => {
                let (wire_id, name, shared_file) = self.resolve_account_selector(&token, &account_id).await?;
                if shared_file {
                    return Err(rejected(409, "multiple accounts share this credential file; refusing file-level removal"));
                }
                let mut url = self.url(self.credential_path());
                url.query_pairs_mut().append_pair("name", &name);
                // A143 / A158: pass receiver-side single-account precondition checked under the
                // proxy lock on both v8 and v0 routes.
                url.query_pairs_mut().append_pair("expected_account_id", &wire_id);
                self.send(&token, Method::DELETE, url, None, None).await?;
                completed(json!({"removed": true}))
            }
            ProviderCommand::Credential(CredentialCommand::RenewLogin { account_id }) => {
                let targets: Vec<(String, String)> = if let Some(id) = account_id.as_deref().or(intent.target_account_id.as_deref()) {
                    let (wire_id, name, shared_file) = self.resolve_account_selector(&token, id).await?;
                    if shared_file {
                        return Err(rejected(409, "multiple accounts share this credential file; refusing file-level renewal"));
                    }
                    vec![(name, wire_id)]
                } else {
                    // A143 / A158: preflight every family filename against ALL inventory rows
                    // before the first POST and bind each renewal to its canonical wire ID so
                    // shared multi-account files or TOCTOU swaps fail closed with zero mutations.
                    let files = self.inventory(&token).await?;
                    let all_rows = rows(&files["files"]);
                    let mut file_counts: BTreeMap<&str, usize> = BTreeMap::new();
                    for row in all_rows {
                        if let Some(name) = str_field(&row["name"]) {
                            *file_counts.entry(name).or_insert(0) += 1;
                        }
                    }
                    let mut selected: BTreeMap<String, String> = BTreeMap::new();
                    for row in all_rows.iter().filter(|row| self.matches_family(row)) {
                        let Some(name) = str_field(&row["name"]) else { continue };
                        if file_counts.get(name).copied().unwrap_or(0) > 1 {
                            return Err(rejected(409, "multiple accounts share a credential file; refusing file-level renewal"));
                        }
                        let Some(wire_id) = row_canonical_id(row) else {
                            return Err(rejected(409, "ambiguous or conflicting account identity"));
                        };
                        if self.row_lane_conflicts_with_family(row) || self.resolve_family_account(wire_id, None, Some(&files)).is_none() {
                            return Err(rejected(409, "ambiguous or conflicting account identity"));
                        }
                        if selected.insert(name.to_owned(), wire_id.to_owned()).is_some() {
                            return Err(rejected(409, "multiple accounts share a credential file; refusing file-level renewal"));
                        }
                    }
                    selected.into_iter().collect()
                };
                let mut renewed = 0;
                for (name, wire_id) in targets {
                    if let Err(error) = self
                        .update(&token, Method::POST, "/credentials/refresh", json!({"name": name, "expected_account_id": wire_id}))
                        .await
                    {
                        return if renewed == 0 {
                            Err(error)
                        } else {
                            Err(ambiguous("proxy credential renewal may only be partially applied"))
                        };
                    }
                    renewed += 1;
                }
                completed(json!({"renewed": renewed}))
            }
            ProviderCommand::Routing(command) => self.submit_routing(&token, intent, command).await,
            ProviderCommand::KeyGroup(command) => self.update_groups(&token, ProviderCommand::KeyGroup(command)).await,
            ProviderCommand::Model(ModelCommand::DiscoverModels { group_id }) => self.discover(&token, group_id.as_deref()).await,
            ProviderCommand::Model(command) => self.update_groups(&token, ProviderCommand::Model(command)).await,
            _ => Err(PortError::Unsupported("proxy operation unavailable".into())),
        }
    }

    async fn reconcile_intent(&self, _: &ProviderIntent) -> PortResult<ProviderReconciliation> {
        Ok(ProviderReconciliation::Unknown {
            reason: "proxy does not expose an operation lookup; inspect fresh state before retrying".into(),
        })
    }

    async fn submit_quota(&self, token: &str, intent: &ProviderIntent, command: QuotaCommand) -> PortResult<ProviderDispatch> {
        match command {
            QuotaCommand::RefreshQuota { account_id } | QuotaCommand::RefreshGrants { account_id } => {
                let ids = if let Some(id) = account_id.as_deref().or(intent.target_account_id.as_deref()) {
                    let (row, resolved_auth) = self.quota_account(token, id).await?;
                    vec![resolved_auth_index(&row, resolved_auth)?]
                } else {
                    // The unscoped upstream refresh also touches other tenants of this proxy.
                    // Validate every eligible family row against both endpoints before sending any
                    // refresh so identity/lane contradictions fail closed with zero mutations (A110).
                    let (usage_res, files_res) = tokio::join!(self.quota(token), self.inventory(token));
                    let usage = usage_res?;
                    let files = match files_res {
                        Ok(files) => Some(files),
                        Err(err) if is_unsupported_route(&err) => None,
                        Err(err) => return Err(err),
                    };
                    // R47.9: group ALL matching family usage rows by canonical ID BEFORE skipping
                    // disabled/API-key rows so contradictory duplicate rows (e.g. one enabled and
                    // one disabled) fail closed with 409 and zero POSTs, matching targeted refresh.
                    let mut grouped: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
                    for row in rows(&usage["credentials"]) {
                        if !self.matches_family(row) {
                            continue;
                        }
                        if self.row_lane_conflicts_with_family(row) {
                            return Err(rejected(400, "account lane does not belong to provider"));
                        }
                        let Some(wire_id) = row_canonical_id(row) else {
                            if row["disabled"].as_bool() == Some(true) || row["api_key"].is_object() {
                                continue;
                            }
                            return Err(rejected(409, "ambiguous or conflicting account identity"));
                        };
                        grouped.entry(wire_id).or_default().push(row);
                    }
                    let mut ids = Vec::new();
                    let mut seen = BTreeSet::new();
                    for (wire_id, id_rows) in grouped {
                        validate_usage_rows_for_id(&id_rows)?;
                        if id_rows[0]["disabled"].as_bool() == Some(true) || id_rows[0]["api_key"].is_object() {
                            continue;
                        }
                        let Some((_, resolved_auth, _)) = self.resolve_family_account(wire_id, Some(&usage), files.as_ref()) else {
                            return Err(rejected(409, "ambiguous or conflicting account identity"));
                        };
                        let Some(idx) = str_field(&id_rows[0]["auth_index"]).map(str::to_owned).or(resolved_auth) else {
                            return Err(rejected(409, "proxy has not supplied an auth index"));
                        };
                        if auth_index_collides_with_other_row(wire_id, &idx, Some(&usage), files.as_ref()) {
                            return Err(rejected(409, "ambiguous or conflicting account identity"));
                        }
                        if seen.insert(idx.clone()) {
                            ids.push(idx);
                        }
                    }
                    ids
                };
                let mut refreshed = 0;
                for index in ids {
                    let reply = self.update(token, Method::POST, "/usage/refresh", json!({"auth_index": index})).await;
                    let reply = match reply {
                        Err(error) if refreshed == 0 => return Err(error),
                        Err(_) => return Err(ambiguous("proxy quota refresh was partially applied")),
                        Ok(response) => mutation_body(response).await?,
                    };
                    if reply["errors"].as_object().is_some_and(|errors| !errors.is_empty()) {
                        // A127: preserve partial-application ambiguity when an earlier refresh succeeded.
                        return if refreshed == 0 {
                            Err(rejected(502, "proxy reported a quota refresh failure"))
                        } else {
                            Err(ambiguous("proxy quota refresh was partially applied"))
                        };
                    }
                    refreshed += 1;
                }
                completed(json!({"refreshed": refreshed}))
            }
            QuotaCommand::ClaimResetGrant { account_id, grant_id } => {
                // R47.10 + R48.7 + R50.10 + R53.1: inspect ALL compatible usage rows for this
                // account, rank explicit `grants` array entries ahead of legacy `reset_credits`
                // aggregates BEFORE checking `applicable`, so an explicit non-applicable grant
                // is rejected instead of falling through to a legacy aggregate.
                let (matching_rows, resolved_auth, _) = self.quota_account_rows_with_lane(token, &account_id).await?;
                let index = resolved_auth_index(&matching_rows[0], resolved_auth)?;
                let now = Utc::now();
                let (credits, grant) = matching_rows
                    .iter()
                    .flat_map(|row| {
                        let credits = &row["reset_credits"];
                        reset_grants_for_family_tagged(&self.descriptor.family, credits, now)
                            .into_iter()
                            .filter(|(_, g)| g.grant_id == grant_id)
                            .map(move |(is_explicit, g)| (is_explicit, credits, g))
                    })
                    .max_by(|(e1, _, g1), (e2, _, g2)| e1.cmp(e2).then_with(|| reset_grant_rank_cmp(g1, g2)))
                    .map(|(_, credits, grant)| (credits, grant))
                    .ok_or_else(|| rejected(409, "selected reset grant is not applicable"))?;
                if !grant.applicable {
                    return Err(rejected(409, "selected reset grant is not applicable"));
                }
                let mut payload = json!({"auth_index": index});
                if credits.get("grants").is_some() {
                    payload["grant_id"] = json!(grant.grant_id);
                } else if self.descriptor.family != "codex" {
                    return Err(PortError::Unsupported("proxy must expose an explicit grant for this provider".into()));
                }
                let reply = mutation_body(self.update(token, Method::POST, "/usage/reset-credit", payload).await?).await?;
                match reply["code"].as_str() {
                    Some("reset") => completed(
                        json!({"reset_applied": true, "windows_reset": uint(&reply["windows_reset"]), "refresh_failed": !reply["refresh_error"].is_null()}),
                    ),
                    Some("no_credit" | "nothing_to_reset" | "already_redeemed") => {
                        Err(rejected(409, "proxy did not spend the selected reset grant"))
                    }
                    _ => Err(ambiguous("proxy reset grant outcome was not recognized")),
                }
            }
            QuotaCommand::TriggerRollingStart { account_id, model_id, scope } => {
                let (row, resolved_auth) = self.quota_account(token, &account_id).await?;
                let index = resolved_auth_index(&row, resolved_auth)?;
                self.update(token, Method::POST, "/usage/start-window", json!({"auth_index": index, "model": model_id, "scope": scope}))
                    .await?;
                completed(json!({"window_started": true}))
            }
            QuotaCommand::ConfigureRollingStarter { mut config } => {
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                if config.provider_id.as_deref() == Some(self.descriptor.id.as_str()) {
                    config.provider_id = Some(self.descriptor.family.clone());
                }
                let response = self
                    .send_expected(
                        token,
                        Method::PUT,
                        self.url("/usage/rolling-starter"),
                        Some(&json!(config)),
                        None,
                        intent.expected_revision,
                    )
                    .await?;
                let rev = routing_revision(&response);
                let body = parse_applied_starter_body(mutation_body(response).await?, "proxy rolling starter update")?;
                completed(with_revision(body, rev))
            }
            QuotaCommand::ResetRollingStarter => {
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                let response = self
                    .send_expected(token, Method::DELETE, self.url("/usage/rolling-starter"), None, None, intent.expected_revision)
                    .await?;
                let rev = routing_revision(&response);
                let body = parse_applied_starter_body(mutation_body(response).await?, "proxy rolling starter reset")?;
                completed(with_revision(body, rev))
            }
            QuotaCommand::SweepRollingStarts => {
                let mut url = self.url("/usage/start-window/sweep");
                url.query_pairs_mut().append_pair("family", &self.descriptor.family);
                let response = self.send(token, Method::POST, url, None, None).await?;
                completed(mutation_body(response).await?)
            }
        }
    }

    async fn submit_account(&self, token: &str, command: AccountCommand) -> PortResult<ProviderDispatch> {
        let (suffix, mut body, id) = match command {
            AccountCommand::SetEnabled { account_id, enabled } => ("/status", json!({"disabled": !enabled}), account_id),
            AccountCommand::SetPriority { account_id, priority } => ("/fields", json!({"priority": priority}), account_id),
            AccountCommand::SetNote { account_id, note } => ("/fields", json!({"note": note}), account_id),
            AccountCommand::SetWeight { account_id, weight } => ("/fields", json!({"weight": weight}), account_id),
            AccountCommand::SetCapacity { account_id, plan, tier_multiplier } => {
                ("/fields", json!({"plan": plan, "tier_multiplier": tier_multiplier}), account_id)
            }
            _ => return Err(PortError::Unsupported("proxy account operation unavailable".into())),
        };
        let (wire_id, name, shared_file) = self.resolve_account_selector(token, &id).await?;
        if shared_file {
            if !self.v8 {
                return Err(rejected(409, "multiple accounts share this credential file; proxy requires unique selector"));
            }
            // A125: never send a bare multi-account filename; address the specific account_id.
            body["account_id"] = json!(wire_id);
        } else {
            body["name"] = json!(name);
        }
        self.update(token, Method::PATCH, &format!("{}{suffix}", self.credential_path()), body).await?;
        completed(json!({"applied": true}))
    }

    async fn submit_routing(&self, token: &str, intent: &ProviderIntent, command: RoutingCommand) -> PortResult<ProviderDispatch> {
        let validate_lane = |lane: &str| {
            canonical_routing_lane(lane)
                .filter(|lane| lane_belongs_to_provider(&self.descriptor.family, lane))
                .ok_or_else(|| rejected(400, "lane does not belong to provider"))
        };
        match command {
            RoutingCommand::SetPoolOverride { account_id, lane } => {
                if account_id.is_none() && lane.is_some() {
                    return Err(rejected(400, "use clear_lane_override to clear a lane"));
                }
                if account_id.is_none() && lane.is_none() && family_has_multiple_lanes(&self.descriptor.family) {
                    return Err(PortError::Unsupported(
                        "direct proxy override clear requires an explicit lane for multi-lane providers; use clear_lane_override".into(),
                    ));
                }
                let lane = lane.as_deref().map(validate_lane).transpose()?;
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                let (index, effective_lane) = match &account_id {
                    Some(id) => {
                        let (row, resolved_auth, resolved_lane) = self.quota_account_with_lane(token, id).await?;
                        // A314: use the cross-endpoint `resolved_lane` (which honors explicit
                        // `"lane": null` clears on inventory rows) rather than re-inferring from
                        // the quota row's `provider` field.
                        let row_lane = resolved_lane;
                        if explicit_lane_present(&row) && wire_lane(&row).is_none() {
                            return Err(rejected(400, "account lane does not belong to provider"));
                        }
                        if let Some(actual_lane) = row_lane
                            && !lane_belongs_to_provider(&self.descriptor.family, actual_lane)
                        {
                            return Err(rejected(400, "account lane does not belong to provider"));
                        }
                        if let (Some(req_lane), Some(actual_lane)) = (lane, row_lane)
                            && req_lane != actual_lane
                        {
                            return Err(rejected(400, "account does not belong to lane"));
                        }
                        let effective = lane.or(row_lane);
                        if family_has_multiple_lanes(&self.descriptor.family) && effective.is_none() {
                            return Err(rejected(400, "account lane could not be determined"));
                        }
                        (resolved_auth_index(&row, resolved_auth)?, effective)
                    }
                    None => (String::new(), lane),
                };
                let body = json!({"provider": effective_lane.unwrap_or(&self.descriptor.family), "auth_index": index});
                let response = self
                    .send_expected(token, Method::PUT, self.url("/routing/preferred-auth"), Some(&body), None, intent.expected_revision)
                    .await?;
                let rev = routing_revision(&response);
                completed(with_revision(
                    json!({"applied": true, "override_enabled": !index.is_empty(), "lane": effective_lane, "applied_account_id": account_id}),
                    rev,
                ))
            }
            RoutingCommand::ClearLaneOverride { lane } => {
                let lane = validate_lane(&lane)?;
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                let body = json!({"provider": lane, "auth_index": ""});
                let response = self
                    .send_expected(token, Method::PUT, self.url("/routing/preferred-auth"), Some(&body), None, intent.expected_revision)
                    .await?;
                let rev = routing_revision(&response);
                completed(with_revision(json!({"applied": true, "override_enabled": false, "lane": lane, "applied_account_id": null}), rev))
            }
            RoutingCommand::MoveConversation { session_id, target_account_id, include_subagents } => {
                if !include_subagents {
                    return Err(PortError::Unsupported("proxy moves always include subagents".into()));
                }
                let (row, resolved_auth) = self.quota_account(token, &target_account_id).await?;
                let index = resolved_auth_index(&row, resolved_auth)?;
                let reply = self
                    .update(token, Method::POST, "/routing/move-session", json!({"session_id": session_id, "auth_index": index}))
                    .await?;
                let reply = mutation_body(reply).await?;
                completed(json!({"applied": true, "bindings_moved": uint(&reply["bound"])}))
            }
            RoutingCommand::ResetRoutePolicy if self.v8 => {
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                let response =
                    self.send_expected(token, Method::DELETE, self.url("/routing/policy"), None, None, intent.expected_revision).await?;
                let rev = routing_revision(&response);
                let (mut policy, observed_fields) = parse_applied_routing_policy(mutation_body(response).await?, "proxy policy reset")?;
                if let Some(raw_preferred) = policy.preferred_account_id.as_deref() {
                    let (usage_res, files_res) = tokio::join!(self.quota_with_revision(token), self.inventory(token));
                    let (usage, usage_rev) = match usage_res {
                        Ok((u, r)) => (Some(u), r),
                        Err(err) if is_unsupported_route(&err) => (None, None),
                        Err(_) => return Err(ambiguous("proxy policy reset could not verify preferred account")),
                    };
                    // A123: post-write identity evidence must match the applied routing revision
                    // whenever `/usage/windows` is supported (A83 keeps 404 inventory-only fallback).
                    if usage.is_some() && usage_rev != rev {
                        return Err(ambiguous("proxy policy reset preferred account evidence did not match applied revision"));
                    }
                    let files = match files_res {
                        Ok(f) => Some(f),
                        Err(err) if is_unsupported_route(&err) => None,
                        Err(_) => return Err(ambiguous("proxy policy reset could not verify preferred account")),
                    };
                    let resolved = self
                        .resolve_preferred_account_id(raw_preferred, usage.as_ref(), files.as_ref())
                        .ok_or_else(|| ambiguous("proxy policy reset returned an unresolvable preferred account"))?;
                    policy.preferred_account_id = Some(resolved);
                }
                completed(with_revision(policy_receipt_body(&policy, observed_fields.as_ref(), false), rev))
            }
            RoutingCommand::SetRoutePolicy { mut policy } if self.v8 => {
                if let Some(expected) = intent.expected_revision {
                    self.ensure_revision_guard(token, expected).await?;
                }
                if let Some(id) = policy.preferred_account_id.as_deref() {
                    let wire_id = id
                        .strip_prefix(&self.descriptor.id)
                        .and_then(|suffix| suffix.strip_prefix(':'))
                        .filter(|s| !s.is_empty())
                        .ok_or(PortError::NotFound)?;
                    let (quota_result, files_result) = tokio::join!(self.quota(token), self.inventory(token));
                    let usage = match quota_result {
                        Ok(u) => Some(u),
                        Err(err) if is_unsupported_route(&err) => None,
                        Err(err) => return Err(err),
                    };
                    let files = match files_result {
                        Ok(f) => Some(f),
                        Err(err) if is_unsupported_route(&err) => None,
                        Err(err) => return Err(err),
                    };
                    if usage.is_none() && files.is_none() {
                        return Err(PortError::NotFound);
                    }
                    let Some((resolved_hub_id, auth, _)) = self.resolve_family_account(wire_id, usage.as_ref(), files.as_ref()) else {
                        return Err(PortError::NotFound);
                    };
                    // A124: outbound policy selection requires an exact canonical Hub account ID,
                    // never accepting a raw wire auth_index disguised as a Hub ID.
                    if resolved_hub_id != id {
                        return Err(PortError::NotFound);
                    }
                    // R47.6: apply the same outbound selector collision guard used by
                    // `SetPoolOverride` so a generated `{family}:{id}` selector on another row
                    // cannot hijack `PUT /routing/policy`.
                    let wire_pref = auth.unwrap_or_else(|| wire_id.to_owned());
                    if auth_index_collides_with_other_row(wire_id, &wire_pref, usage.as_ref(), files.as_ref()) {
                        return Err(rejected(409, "ambiguous or conflicting account identity"));
                    }
                    policy.preferred_account_id = Some(wire_pref);
                }
                let mut put_req = self.http.put(self.url("/routing/policy")).bearer_auth(token).timeout(Duration::from_secs(70));
                put_req = if policy.omit_weekly_forecast_rescue {
                    put_req.json(&policy.update_body().map_err(|error| PortError::Unsupported(error.to_string()))?)
                } else {
                    put_req.json(&policy)
                };
                if let Some(expected) = intent.expected_revision {
                    put_req = put_req.header(EXPECTED_REVISION_HEADER, expected.to_string());
                }
                let put_response = put_req.send().await.map_err(|error| {
                    let reason = if error.is_timeout() { "request timed out" } else { "request failed" };
                    let message = format!("proxy management update: {reason}");
                    if !error.is_connect() && !error.is_builder() { PortError::Ambiguous(message) } else { PortError::Unreachable(message) }
                })?;
                let put_status = put_response.status();
                if put_status.is_success() {
                    let rev = routing_revision(&put_response);
                    let (mut applied_policy, observed_fields) =
                        parse_applied_routing_policy(mutation_body(put_response).await?, "proxy routing policy update")?;
                    let rescue_observed =
                        observed_fields.as_ref().is_none_or(|fields| fields.contains(&ObservedPolicyField::WeeklyForecastRescue));
                    if (intent.require_rescue_confirmation && !rescue_observed)
                        || (rescue_observed
                            && !policy.omit_weekly_forecast_rescue
                            && applied_policy.weekly_forecast_rescue != policy.weekly_forecast_rescue)
                    {
                        return Err(ambiguous("proxy did not confirm the requested weekly forecast rescue policy"));
                    }
                    if let Some(raw_preferred) = applied_policy.preferred_account_id.as_deref() {
                        // Always verify the echoed preferred account against fresh, generation-matched
                        // post-write evidence so stale/later snapshots cannot misattribute identity (A108, A123).
                        let (usage_res, files_res) = tokio::join!(self.quota_with_revision(token), self.inventory(token));
                        let (usage, usage_rev) = match usage_res {
                            Ok((u, r)) => (Some(u), r),
                            Err(err) if is_unsupported_route(&err) => (None, None),
                            Err(_) => return Err(ambiguous("proxy routing policy update could not verify preferred account")),
                        };
                        if usage.is_some() && usage_rev != rev {
                            return Err(ambiguous("proxy routing policy update preferred account evidence did not match applied revision"));
                        }
                        let files = match files_res {
                            Ok(f) => Some(f),
                            Err(err) if is_unsupported_route(&err) => None,
                            Err(_) => return Err(ambiguous("proxy routing policy update could not verify preferred account")),
                        };
                        let resolved = self
                            .resolve_preferred_account_id(raw_preferred, usage.as_ref(), files.as_ref())
                            .ok_or_else(|| ambiguous("proxy routing policy update returned an unresolvable preferred account"))?;
                        applied_policy.preferred_account_id = Some(resolved);
                    }
                    completed(with_revision(policy_receipt_body(&applied_policy, observed_fields.as_ref(), true), rev))
                } else if matches!(put_status.as_u16(), 404 | 405 | 501) {
                    let strategy = match policy.strategy {
                        RouteStrategy::TierAscending => "tier-ascending",
                        RouteStrategy::CapacityBalanced => "capacity-balanced",
                        RouteStrategy::SoonestReset => "soonest-reset",
                        RouteStrategy::FillFirst => "fill-first",
                        RouteStrategy::RoundRobin => "round-robin",
                        RouteStrategy::WeightedRoundRobin => "weighted-round-robin",
                    };
                    let defaults = RoutingPolicy::default();
                    if policy.preferred_account_id.is_some()
                        || policy.switch_on_server_error != defaults.switch_on_server_error
                        || policy.failover_cooldown_secs != defaults.failover_cooldown_secs
                        || policy.near_reset_wait_secs != defaults.near_reset_wait_secs
                        || policy.first_byte_timeout_secs != defaults.first_byte_timeout_secs
                        || intent.require_rescue_confirmation
                    {
                        return Err(PortError::Unsupported("proxy routing policy contains fields not writable by this adapter".into()));
                    }
                    if ![0, defaults.session_affinity_secs].contains(&policy.session_affinity_secs) {
                        return Err(PortError::Unsupported("proxy routing supports only an affinity toggle".into()));
                    }
                    let key_order = match policy.api_key_order {
                        ApiKeyOrder::KeysFirst => "api-key",
                        ApiKeyOrder::KeysLast => "oauth",
                        ApiKeyOrder::SubscriptionsOnly => {
                            return Err(PortError::Unsupported("proxy cannot exclude API keys via this policy".into()));
                        }
                    };
                    let (_, etag, current_rev) = self.config(token).await?;
                    if let Some(expected) = intent.expected_revision {
                        match current_rev {
                            Some(current) if current == expected => {}
                            Some(_) => return Err(rejected(409, "stale routing configuration revision")),
                            None => {
                                return Err(PortError::Unsupported(
                                    "upstream proxy does not expose a routing revision for guarded fallback writes".into(),
                                ));
                            }
                        }
                    }
                    let patch = json!({
                        "strategy": strategy,
                        "session-affinity": policy.session_affinity_secs > 0,
                        "prefer-auth-kind": key_order,
                    });
                    let patch_response = self
                        .send_expected(
                            token,
                            Method::PATCH,
                            self.url("/config/routing"),
                            Some(&patch),
                            Some(etag),
                            intent.expected_revision,
                        )
                        .await?;
                    let rev = routing_revision(&patch_response);
                    completed(with_revision(
                        json!({"applied": true, "observed_policy_fields": ["strategy", "session_affinity_secs", "api_key_order"]}),
                        rev,
                    ))
                } else if put_status.is_server_error() {
                    Err(PortError::Ambiguous(format!("proxy management update: HTTP {}", put_status.as_u16())))
                } else {
                    Err(PortError::Rejected {
                        status: put_status.as_u16(),
                        message: format!("proxy management update: HTTP {}", put_status.as_u16()),
                    })
                }
            }
            RoutingCommand::SetRoutePolicy { policy } => {
                if intent.expected_revision.is_some() {
                    return Err(PortError::Unsupported("legacy proxy does not support guarded routing policy writes".into()));
                }
                let strategy = match policy.strategy {
                    RouteStrategy::TierAscending => "tier-ascending",
                    RouteStrategy::CapacityBalanced => "capacity-balanced",
                    RouteStrategy::SoonestReset => "soonest-reset",
                    RouteStrategy::FillFirst => "fill-first",
                    RouteStrategy::RoundRobin => "round-robin",
                    RouteStrategy::WeightedRoundRobin => "weighted-round-robin",
                };
                let defaults = RoutingPolicy::default();
                if policy.preferred_account_id.is_some()
                    || policy.switch_on_server_error != defaults.switch_on_server_error
                    || policy.failover_cooldown_secs != defaults.failover_cooldown_secs
                    || policy.near_reset_wait_secs != defaults.near_reset_wait_secs
                    || policy.first_byte_timeout_secs != defaults.first_byte_timeout_secs
                    || intent.require_rescue_confirmation
                {
                    return Err(PortError::Unsupported("proxy routing policy contains fields not writable by this adapter".into()));
                }
                if policy.api_key_order != defaults.api_key_order || policy.session_affinity_secs != defaults.session_affinity_secs {
                    return Err(PortError::Unsupported("legacy proxy only supports changing the routing strategy".into()));
                }
                self.update(token, Method::PUT, "/routing/strategy", json!({"value": strategy})).await?;
                completed(json!({"applied": true, "observed_policy_fields": ["strategy"]}))
            }
            _ => Err(PortError::Unsupported("proxy routing operation unavailable".into())),
        }
    }

    async fn update_groups(&self, token: &str, command: ProviderCommand) -> PortResult<ProviderDispatch> {
        let family =
            config_family(&self.descriptor.family).ok_or_else(|| PortError::Unsupported("proxy key-group family is unsupported".into()))?;
        let (config, etag, _) = self.config(token).await?;
        let configured_groups = &config["api-keys"][family];
        if (!config["api-keys"].is_null() && !config["api-keys"].is_object())
            || (!configured_groups.is_null() && !configured_groups.is_array())
        {
            return Err(PortError::Unreachable("proxy config read: invalid key group layout".into()));
        }
        let mut groups = rows(configured_groups).to_vec();
        let find = |groups: &[Value], id: &str| {
            groups
                .iter()
                .position(|group| str_field(&group["name"]).is_some_and(|name| self.group_id(family, name) == id))
                .ok_or(PortError::NotFound)
        };
        let mut result_id = None;
        match command {
            ProviderCommand::KeyGroup(KeyGroupCommand::UpsertGroup {
                group_id,
                family: requested_family,
                name,
                base_url: origin,
                enabled,
                request_identity,
                configured_models,
                aliases,
            }) => {
                if requested_family != family || name.trim() != name || name.is_empty() {
                    return Err(rejected(400, "proxy key group requires a matching family and nonempty name"));
                }
                if request_identity != RequestIdentityMode::Api && family != "claude" {
                    return Err(PortError::Unsupported("proxy request identity is only configurable for Claude".into()));
                }
                let origin = origin.as_deref().map(base_url).transpose()?.map(|url| url.to_string());
                let index = group_id.as_deref().map(|id| find(&groups, id)).transpose()?;
                if groups.iter().enumerate().any(|(i, g)| Some(i) != index && str_field(&g["name"]) == Some(name.as_str())) {
                    return Err(rejected(409, "proxy key group name already exists"));
                }
                let mut fresh = json!({"keys": []});
                let group = index.map_or(&mut fresh, |i| &mut groups[i]);
                group["name"] = json!(name);
                group["disabled"] = json!(!enabled);
                if let Some(origin) = origin {
                    group["base-url"] = json!(origin);
                } else if let Some(fields) = group.as_object_mut() {
                    fields.remove("base-url");
                }
                set_models(group, configured_models, aliases);
                if family == "claude" {
                    set_identity(group, request_identity);
                }
                result_id = Some(self.group_id(family, &name));
                if index.is_none() {
                    groups.push(fresh);
                }
            }
            ProviderCommand::KeyGroup(KeyGroupCommand::DeleteGroup { group_id }) => {
                let index = find(&groups, &group_id)?;
                groups.remove(index);
            }
            ProviderCommand::KeyGroup(KeyGroupCommand::SetGroupEnabled { group_id, enabled }) => {
                let index = find(&groups, &group_id)?;
                groups[index]["disabled"] = json!(!enabled);
            }
            ProviderCommand::KeyGroup(KeyGroupCommand::ToggleKey { group_id, key_id, enabled }) => {
                let index = find(&groups, &group_id)?;
                let key = groups[index]["keys"]
                    .as_array_mut()
                    .and_then(|keys| {
                        keys.iter_mut()
                            .find(|key| str_field(&key["api-key"]).is_some_and(|secret| fingerprint("spillway-key", secret) == key_id))
                    })
                    .ok_or(PortError::NotFound)?;
                key["disabled"] = json!(!enabled);
            }
            ProviderCommand::KeyGroup(KeyGroupCommand::SetRequestIdentity { group_id, mode }) => {
                let index = find(&groups, &group_id)?;
                set_identity(&mut groups[index], mode);
            }
            ProviderCommand::Model(ModelCommand::SetModels { group_id, models }) => {
                let index = find(&groups, &group_id)?;
                let aliases = group_models(&groups[index]).1.into_iter().filter(|a| models.contains(&a.target_model_id)).collect();
                set_models(&mut groups[index], models, aliases);
            }
            ProviderCommand::Model(ModelCommand::SetAliases { group_id, aliases }) => {
                let index = find(&groups, &group_id)?;
                let models = group_models(&groups[index]).0;
                set_models(&mut groups[index], models, aliases);
            }
            _ => return Err(PortError::Unsupported("proxy key operation unavailable".into())),
        }
        self.send(token, Method::PUT, self.url(&format!("/config/api-keys/{family}")), Some(&json!(groups)), Some(etag)).await?;
        completed(json!({"applied": true, "group_id": result_id}))
    }

    fn group_id(&self, family: &str, name: &str) -> String {
        format!("{}:{family}:{}", self.descriptor.id, fingerprint("spillway-group", name))
    }

    async fn discover(&self, token: &str, group_id: Option<&str>) -> PortResult<ProviderDispatch> {
        let mut models = BTreeMap::<String, DiscoveredModel>::new();
        if let Some(id) = group_id {
            if !self.v8 {
                return Err(PortError::Unsupported("legacy proxy does not expose grouped models".into()));
            }
            let config = self.get(token, self.url("/config")).await?;
            let groups = self.groups(&config, Utc::now());
            let group = groups.iter().find(|group| group.id == id).ok_or(PortError::NotFound)?;
            let body = self.get(token, self.url(&format!("/routing/model-definitions/{}", group.family))).await?;
            for raw in rows(&body["models"]) {
                if let Some(model) = str_field(&raw["id"]) {
                    models.insert(
                        model.into(),
                        discovered(
                            &self.descriptor,
                            model,
                            str_field(&raw["display_name"]).or_else(|| str_field(&raw["name"])),
                            Some(id),
                            Utc::now(),
                        ),
                    );
                }
            }
        } else {
            let files = self.inventory(token).await?;
            for file in rows(&files["files"]).iter().filter(|file| self.matches_family(file)) {
                let Some(name) = str_field(&file["name"]) else { continue };
                let mut url = self.url(&format!("{}/models", self.credential_path()));
                url.query_pairs_mut().append_pair("name", name);
                let body = self.get(token, url).await?;
                for raw in rows(&body["models"]) {
                    if let Some(id) = str_field(&raw["id"]) {
                        models.insert(id.into(), discovered(&self.descriptor, id, str_field(&raw["display_name"]), None, Utc::now()));
                    }
                }
            }
        }
        let count = models.len();
        let mut cache = self.discovered.write().await;
        cache.retain(|model| model.group_id.as_deref() != group_id);
        cache.extend(models.into_values());
        completed(
            json!({"models_discovered": count, "source": if group_id.is_some() { "proxy_model_definitions" } else { "proxy_inventory" }}),
        )
    }

    fn groups(&self, config: &Value, at: DateTime<Utc>) -> Vec<KeyGroup> {
        let Some(family) = config_family(&self.descriptor.family) else { return Vec::new() };
        rows(&config["api-keys"][family])
            .iter()
            .filter_map(|raw| {
                let name = str_field(&raw["name"])?;
                let (configured_models, aliases) = group_models(raw);
                let keys: Vec<_> = rows(&raw["keys"])
                    .iter()
                    .enumerate()
                    .filter_map(|(index, key)| {
                        let secret = str_field(&key["api-key"])?;
                        let hint = if secret.len() >= 12 {
                            format!("••••{}", secret.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect::<String>())
                        } else {
                            "••••".into()
                        };
                        Some(MaskedApiKey {
                            id: fingerprint("spillway-key", secret),
                            label: format!("Key {}", index + 1),
                            key_hint: hint,
                            enabled: key["disabled"].as_bool() != Some(true),
                            created_at: at,
                            last_used_at: None,
                            success_count: 0,
                            failure_count: 0,
                        })
                    })
                    .collect();
                Some(KeyGroup {
                    id: self.group_id(family, name),
                    provider_id: self.descriptor.id.clone(),
                    family: family.into(),
                    name: name.into(),
                    base_url: str_field(&raw["base-url"]).and_then(|url| base_url(url).ok()).map(|url| url.to_string()),
                    enabled: raw["disabled"].as_bool() != Some(true),
                    request_identity: if family == "claude"
                        && rows(&raw["keys"]).iter().any(|key| key["cloak"]["mode"].as_str() == Some("auto"))
                    {
                        RequestIdentityMode::AutoClient
                    } else {
                        RequestIdentityMode::Api
                    },
                    keys,
                    configured_models,
                    discovered_models: Vec::new(),
                    aliases,
                    updated_at: at,
                })
            })
            .collect()
    }
}

typed_facets!(SpillwayProxyProvider:
    quota => QuotaCommand, Quota, QUOTA;
    accounts => AccountCommand, Account, ACCOUNTS;
    credentials => CredentialCommand, Credential, CREDENTIALS;
    key_groups => KeyGroupCommand, KeyGroup, KEY_GROUPS;
    models => ModelCommand, Model, MODELS;
    routing => RoutingCommand, Routing, ROUTING;
);

#[async_trait]
impl ModelProvider for SpillwayProxyProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        self.descriptor.clone()
    }
    fn facets(&self) -> ProviderFacets<'_> {
        self.command_facets()
    }
    async fn collect(&self) -> PortResult<Option<ObservationBatch>> {
        let token = self.token().await?;
        // R48.4: capture `collected_at` BEFORE issuing concurrent reads so a slow unrelated
        // endpoint (e.g. logs) can never make pre-prune inventory look fresher than a newer prune.
        let at = Utc::now();
        let strategy_path = if self.v8 { "/config/routing/strategy" } else { "/routing/strategy" };
        let config_path = if self.v8 { "/config" } else { "/debug" };
        let log_path = if self.v8 { "/observability/logs" } else { "/logs" };
        let mut logs_url = self.url(log_path);
        logs_url.query_pairs_mut().append_pair("limit", "100");
        let quota = async { if self.v8 { self.quota_with_revision(&token).await } else { Ok((Value::Null, None)) } };
        let strategy = async {
            let response =
                request(self.http.get(self.url(strategy_path)).bearer_auth(&token), "proxy status", false, Duration::from_secs(10)).await?;
            let revision = routing_revision(&response);
            let version = response
                .headers()
                .get("x-cpa-version")
                .and_then(|value| value.to_str().ok())
                .filter(|s| !s.is_empty() && s.len() <= 64 && s.bytes().all(|c| c.is_ascii_alphanumeric() || b".-+_".contains(&c)))
                .map(str::to_owned);
            Ok::<_, PortError>((json_body(response, "proxy status").await?, version, revision))
        };
        let (files, usage, strategy, config, logs, v8_policy, starter) =
            tokio::join!(
                self.inventory(&token),
                quota,
                strategy,
                async {
                    if self.v8 {
                        Ok::<_, PortError>(
                            self.v8_config_with_revision(&token, config_path)
                                .await?
                                .map(|(body, rev)| (body, rev, true, true))
                                .unwrap_or((Value::Null, None, false, false)),
                        )
                    } else {
                        match request(
                            self.http.get(self.url(config_path)).bearer_auth(&token),
                            "proxy management read",
                            false,
                            Duration::from_secs(10),
                        )
                        .await
                        {
                            Ok(response) => {
                                let rev = routing_revision(&response);
                                match json_body(response, "proxy management read").await {
                                    Ok(body) if !body.is_null() => Ok((body, rev, true, true)),
                                    _ => Ok((Value::Null, rev, true, false)),
                                }
                            }
                            Err(_) => Ok((Value::Null, None, false, false)),
                        }
                    }
                },
                self.get(&token, logs_url),
                self.v8_config_with_revision(&token, "/routing/policy"),
                self.v8_config_with_revision(&token, "/usage/rolling-starter"),
            );
        let (config, config_rev, config_responded, config_body_ok): (Value, Option<i64>, bool, bool) = config?;
        let (v8_policy, v8_policy_fields, policy_rev) = match v8_policy? {
            Some((raw, rev)) => {
                let (pol, fields) = parse_routing_policy(raw).map_err(|_| PortError::Unreachable("invalid proxy routing policy".into()))?;
                (Some(pol), fields, rev)
            }
            None => (None, None, None),
        };
        let (starter, starter_rev) = match starter? {
            Some((raw, rev)) => match parse_starter_config(&raw) {
                Ok(Some(cfg)) => (Some(cfg), rev),
                // A137: sparse starter missing required full keys is unobserved rather than certified with defaults.
                Ok(None) => (None, rev),
                Err(_) => return Err(PortError::Unreachable("invalid proxy rolling starter config".into())),
            },
            None => (None, None),
        };
        let files = match files {
            Err(error) if usage.is_err() || !self.v8 => return Err(error),
            other => other,
        };
        let mut accounts = BTreeMap::new();
        let files_available = files.is_ok();
        let files_unsupported_route = files.as_ref().err().is_some_and(is_unsupported_route);
        let usage_unavailable_route = usage.as_ref().err().is_some_and(is_unsupported_route);
        let quota_available = usage.is_ok();
        let (usage, usage_rev) = usage.unwrap_or((Value::Null, None));
        let files = files.unwrap_or_default();
        let mut conflicting_accounts = BTreeSet::new();
        let mut unidentifiable_preference = false;
        let mut missing_preference_evidence = false;
        let mut conflicting_preference_evidence = false;
        // R48.8: validate duplicate `/usage/windows` rows per canonical ID BEFORE publishing
        // accounts or grants so contradictory switchability/enabled/preferred metadata is never
        // published in a row-order-dependent way (matching dispatch).
        let mut usage_rows_by_id: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
        for row in rows(&usage["credentials"]).iter().filter(|row| self.matches_family(row)) {
            if let Some(id) = row_canonical_id(row) {
                usage_rows_by_id.entry(id).or_default().push(row);
            }
        }
        for (id, id_rows) in &usage_rows_by_id {
            if validate_usage_rows_for_id(id_rows).is_err() {
                conflicting_accounts.insert((*id).to_owned());
                conflicting_preference_evidence = true;
            }
        }
        for (raw, quota_row) in rows(&files["files"])
            .iter()
            .map(|row| (row, false))
            .chain(rows(&usage["credentials"]).iter().map(|row| (row, true)))
            .filter(|(row, _)| self.matches_family(row))
        {
            let quota_enabled = raw["disabled"].as_bool() != Some(true);
            let quota_pref = if quota_row { raw.get("preferred").and_then(Value::as_bool) } else { None };
            if quota_row && quota_enabled && quota_pref.is_none() {
                // A144: require explicit boolean `preferred` on enabled `/usage/windows` rows
                // before declaring live preferences observed.
                missing_preference_evidence = true;
            }
            let Some(id) = row_canonical_id(raw) else {
                // A99: an unidentifiable preferred row cannot be skipped silently or it
                // would publish an authoritative empty preference map.
                if quota_row && raw["preferred"].as_bool() == Some(true) {
                    unidentifiable_preference = true;
                }
                continue;
            };
            if conflicting_accounts.contains(id)
                || self.row_lane_conflicts_with_family(raw)
                || self.resolve_family_account(id, Some(&usage), Some(&files)).is_none()
            {
                conflicting_accounts.insert(id.to_owned());
                continue;
            }
            let account = accounts.entry(id).or_insert_with(|| account(&self.descriptor, id, id));
            read_account(account, raw, quota_row, at);
        }
        for id in &conflicting_accounts {
            accounts.remove(id.as_str());
        }
        // Only a real v8 `/usage/windows` read without transient inventory failures, cross-endpoint
        // contradictions, unidentifiable preferred rows, missing boolean `preferred` evidence, or
        // contradictory duplicate usage rows observes live preferences (A70, A73, A86, A90, A98,
        // A99, A144, A159).
        let files_complete_for_identity = files_available || files_unsupported_route;
        let preferences_observed = self.v8
            && quota_available
            && files_complete_for_identity
            && conflicting_accounts.is_empty()
            && !unidentifiable_preference
            && !missing_preference_evidence
            && !conflicting_preference_evidence;
        // R48.9 + R49.9 + A102: retain every distinct grant per account (deduplicated by
        // `(id, grant_id)` across compatible usage rows using strict total-order ranking), sort
        // best-first, and derive each account's inline `reset_grant` from the same ranked winner
        // so `batch.accounts[].reset_grant` and `batch.reset_grants` never disagree.
        for acct in accounts.values_mut() {
            acct.reset_grant = None;
        }
        let mut grants_by_account: BTreeMap<&str, BTreeMap<String, (bool, ResetGrant)>> = BTreeMap::new();
        for row in rows(&usage["credentials"]) {
            if !self.matches_family(row) || self.row_lane_conflicts_with_family(row) {
                continue;
            }
            let Some(id) = row_canonical_id(row) else {
                continue;
            };
            if conflicting_accounts.contains(id) || self.resolve_family_account(id, Some(&usage), Some(&files)).is_none() {
                continue;
            }
            let entry = grants_by_account.entry(id).or_default();
            for (is_explicit, grant) in reset_grants_for_family_tagged(&self.descriptor.family, &row["reset_credits"], at) {
                entry
                    .entry(grant.grant_id.clone())
                    .and_modify(|(existing_explicit, existing)| {
                        if (is_explicit && !*existing_explicit)
                            || (is_explicit == *existing_explicit && reset_grant_ranks_higher(&grant, existing))
                        {
                            *existing_explicit = is_explicit;
                            *existing = grant.clone();
                        }
                    })
                    .or_insert((is_explicit, grant));
            }
        }
        let mut grants: Vec<(String, ResetGrant)> = Vec::new();
        for (id, by_grant_id) in grants_by_account {
            let mut acct_grants: Vec<(bool, ResetGrant)> = by_grant_id.into_values().collect();
            acct_grants
                .sort_by(|(e_a, a), (e_b, b)| (b.applicable, *e_b).cmp(&(a.applicable, *e_a)).then_with(|| reset_grant_rank_cmp(b, a)));
            if let Some(acct) = accounts.get_mut(id) {
                acct.reset_grant = acct_grants.first().map(|(_, g)| g.clone());
            }
            let hub_id = self.account_id(id);
            for (_, grant) in acct_grants {
                grants.push((hub_id.clone(), grant));
            }
        }
        let mut batch = batch(&self.descriptor, "spillway", accounts.into_values().collect(), at);
        batch.source_publisher = Some("spillway-proxy".into());
        batch.reset_grants = grants;
        if batch.accounts.is_empty() {
            batch.health = ProviderHealth::Healthy;
        }
        if !files_available || !quota_available {
            batch.health = ProviderHealth::Degraded;
            batch.status_message = Some("proxy returned only partial account evidence".into());
        }
        let strategy_ok = strategy.is_ok();
        let (strategy, build_version, strategy_rev) = strategy.unwrap_or_default();
        let mut contributing_revs: Vec<Option<i64>> = Vec::new();
        if v8_policy.is_some() {
            contributing_revs.push(policy_rev);
        } else {
            if config_responded {
                contributing_revs.push(config_rev);
            }
            if strategy_ok {
                contributing_revs.push(strategy_rev);
            }
        }
        if starter.is_some() {
            contributing_revs.push(starter_rev);
        }
        if self.v8 {
            contributing_revs.push(usage_rev);
        }
        let present_revs: Vec<i64> = contributing_revs.iter().copied().flatten().collect();
        let revisions_consistent = if present_revs.is_empty() {
            true
        } else {
            present_revs.len() == contributing_revs.len() && present_revs.iter().all(|&r| r == present_revs[0])
        };
        let v0_debug_ok = self.v8 || !config_responded || config_body_ok;
        // On v8 proxies, `/usage/windows` supplies per-account `is_preferred` flags and
        // `applied_preferred_by_lane`. Withhold `routing_status` if `/usage/windows` failed
        // (or returned 404 on a proxy that exposes v8 policy/starter/revisions), so a partial
        // batch never overwrites real preferences with an empty map (A66).
        let usage_complete_for_routing =
            !self.v8 || quota_available || (usage_unavailable_route && v8_policy.is_none() && starter.is_none() && present_revs.is_empty());
        let collected_revision = present_revs.first().copied().unwrap_or(0);
        let parsed_strategy = [
            str_field(&strategy),
            str_field(&strategy["strategy"]),
            str_field(&usage["strategy"]),
            str_field(&config["routing"]["strategy"]),
        ]
        .into_iter()
        .flatten()
        .find_map(parse_route_strategy);
        let route_strategy = parsed_strategy.unwrap_or_default();
        let observed_policy_fields = if v8_policy.is_some() {
            v8_policy_fields
        } else {
            let mut fields = BTreeSet::new();
            if parsed_strategy.is_some() {
                fields.insert(ObservedPolicyField::Strategy);
            }
            if self.v8 && config["routing"]["session-affinity"].as_bool().is_some() {
                fields.insert(ObservedPolicyField::SessionAffinitySecs);
            }
            if self.v8 && matches!(str_field(&config["routing"]["prefer-auth-kind"]), Some("api-key" | "oauth")) {
                fields.insert(ObservedPolicyField::ApiKeyOrder);
            }
            Some(fields)
        };
        let rolling_starter_observed = starter.is_some();
        let mut last_used_by_lane = BTreeMap::new();
        let mut last_used_account = None;
        for account in &batch.accounts {
            if let Some(at) = account.last_used_at {
                let use_at = (at, &account.id);
                last_used_account = last_used_account.max(Some(use_at));
                if let Some(lane) = &account.lane {
                    let last = last_used_by_lane.entry(lane.clone()).or_insert(use_at);
                    *last = (*last).max(use_at);
                }
            }
        }
        let mut policy = v8_policy.unwrap_or_else(|| RoutingPolicy {
            strategy: route_strategy,
            session_affinity_secs: if config["routing"]["session-affinity"].as_bool() == Some(false) {
                0
            } else {
                RoutingPolicy::default().session_affinity_secs
            },
            api_key_order: if str_field(&config["routing"]["prefer-auth-kind"]) == Some("api-key") {
                ApiKeyOrder::KeysFirst
            } else {
                ApiKeyOrder::KeysLast
            },
            ..RoutingPolicy::default()
        });
        let mut policy_preference_verified = true;
        let mut observed_policy_fields = observed_policy_fields;
        let mut unresolvable_policy_fields = BTreeSet::new();
        if let Some(raw_preferred) = policy.preferred_account_id.as_deref() {
            if !files_complete_for_identity || (self.v8 && !quota_available && !usage_unavailable_route) {
                // Inventory is incomplete, so we cannot determine whether the account exists;
                // withhold `routing_status` until inventory is readable.
                policy.preferred_account_id = None;
                policy_preference_verified = false;
            } else {
                match self.resolve_preferred_account_status(raw_preferred, Some(&usage), Some(&files)) {
                    PreferredResolution::Resolved(resolved) => policy.preferred_account_id = Some(resolved),
                    PreferredResolution::ForeignFamily => {
                        // A165: preference unambiguously belongs to a healthy sibling family on the
                        // same router. Withhold `PreferredAccountId` locally without invalidating
                        // the sibling's valid certification.
                        policy.preferred_account_id = None;
                        let mut fields = observed_policy_fields.unwrap_or_else(|| ObservedPolicyField::ALL.into_iter().collect());
                        fields.remove(&ObservedPolicyField::PreferredAccountId);
                        observed_policy_fields = Some(fields);
                    }
                    PreferredResolution::Unresolvable => {
                        // A86 + A155 + A165: inventory is complete and confirmed `preferred_account_id`
                        // is missing, ambiguous, or contradictory router-wide. Emit explicit
                        // invalidation evidence so Hub clears any stale same-revision certification.
                        policy.preferred_account_id = None;
                        unresolvable_policy_fields.insert(ObservedPolicyField::PreferredAccountId);
                        let mut fields = observed_policy_fields.unwrap_or_else(|| ObservedPolicyField::ALL.into_iter().collect());
                        fields.remove(&ObservedPolicyField::PreferredAccountId);
                        observed_policy_fields = Some(fields);
                    }
                }
            }
        }
        // A128: validate at most one preferred account per lane before declaring preferences observed.
        let mut preferences_observed = preferences_observed;
        let mut applied_by_lane = BTreeMap::new();
        if preferences_observed {
            let mut duplicate_or_invalid_preference = false;
            for acct in batch.accounts.iter().filter(|a| a.enabled && a.is_preferred) {
                let Some(lane) = acct.lane.as_ref().filter(|lane| lane_belongs_to_provider(&self.descriptor.family, lane)) else {
                    duplicate_or_invalid_preference = true;
                    break;
                };
                if applied_by_lane.insert(lane.clone(), acct.id.clone()).is_some() {
                    duplicate_or_invalid_preference = true;
                    break;
                }
            }
            if duplicate_or_invalid_preference {
                preferences_observed = false;
                applied_by_lane.clear();
            }
        }
        policy.applied_preferred_by_lane = applied_by_lane;
        policy.last_used_account_id = last_used_account.map(|(_, id)| id.clone());
        policy.last_used_at = last_used_account.map(|(at, _)| at);
        policy.last_used_at_by_lane = last_used_by_lane.iter().map(|(lane, (at, _))| (lane.clone(), *at)).collect();
        policy.last_used_by_lane = last_used_by_lane.into_iter().map(|(lane, (_, id))| (lane, id.clone())).collect();
        let debug_logs = config["debug"].as_bool().or_else(|| config["logging"]["debug"].as_bool()).unwrap_or(false);
        let router_id = self.descriptor.router_id.clone().expect("proxy router ID");
        let proxy_logs = read_logs(&logs.unwrap_or_default());
        let routing_complete = revisions_consistent && usage_complete_for_routing && v0_debug_ok && policy_preference_verified;
        let revision_observed = !present_revs.is_empty();
        // Clear unverified account-level `is_preferred` flags whenever preferences are unobserved
        // or routing is withheld so a first ingest cannot leak stale preferences (A109, A128).
        if !preferences_observed || !routing_complete {
            for account in &mut batch.accounts {
                account.is_preferred = false;
                account.is_preferred_observed = false;
            }
        }
        batch.routing_status = routing_complete.then(|| RoutingView {
            provider_id: self.descriptor.id.clone(),
            router_id: Some(router_id.clone()),
            revision: collected_revision,
            cas_revision: None,
            runtime: Some(ProxyRuntimeStatus {
                router_id,
                running: true,
                endpoint: None,
                port: None,
                lan_bind: false,
                auto_start: false,
                debug_logs,
                build_version,
                client_key_hint: None,
                shared_profile_owner: None,
                crash_restarts: 0,
                last_error: None,
                updated_at: at,
            }),
            policy,
            clients: Vec::new(),
            lockouts: Vec::new(),
            recent_logs: proxy_logs,
            rolling_starter: starter.unwrap_or_default(),
            provenance_version: contracts::providers::ROUTING_PROVENANCE_VERSION,
            revision_observed,
            policy_revision: (unresolvable_policy_fields.is_empty()
                && revision_observed
                && observed_policy_fields
                    .as_ref()
                    .is_none_or(|fields| ObservedPolicyField::LEGACY_WRITABLE.iter().all(|field| fields.contains(field))))
            .then_some(collected_revision),
            rolling_starter_revision: (rolling_starter_observed && revision_observed).then_some(collected_revision),
            preferences_revision: (preferences_observed && revision_observed).then_some(collected_revision),
            preferences_observed,
            observed_policy_fields,
            unresolvable_policy_fields,
            rolling_starter_observed,
        });
        batch.key_groups = self.groups(&config, at);
        batch.models = self.discovered.read().await.clone();
        for group in &mut batch.key_groups {
            group.discovered_models = batch.models.iter().filter(|m| m.group_id.as_ref() == Some(&group.id)).cloned().collect();
        }
        Ok(Some(batch))
    }
}

fn parse_route_strategy(raw: &str) -> Option<RouteStrategy> {
    Some(match raw {
        "round-robin" | "round_robin" => RouteStrategy::RoundRobin,
        "weighted-round-robin" | "weighted_round_robin" => RouteStrategy::WeightedRoundRobin,
        "fill-first" | "fill_first" => RouteStrategy::FillFirst,
        "soonest-reset" | "soonest_reset" => RouteStrategy::SoonestReset,
        "tier-ascending" | "tier_ascending" => RouteStrategy::TierAscending,
        "capacity-balanced" | "capacity_balanced" => RouteStrategy::CapacityBalanced,
        _ => return None,
    })
}

fn resolved_auth_index(row: &Value, resolved_auth: Option<String>) -> PortResult<String> {
    str_field(&row["auth_index"]).map(str::to_owned).or(resolved_auth).ok_or_else(|| rejected(409, "proxy has not supplied an auth index"))
}

// R51.10 + R52.9: tag every grant with whether it came from an explicit `grants` array vs a
// synthesized legacy `reset_credits` aggregate, and mark non-Codex legacy aggregates non-applicable
// so an explicit grant (applicable or not) is never shadowed by a legacy aggregate with a higher count.
fn reset_grants_for_family_tagged(family: &str, credits: &Value, now: DateTime<Utc>) -> Vec<(bool, ResetGrant)> {
    let is_explicit = credits.get("grants").is_some();
    let mut grants = reset_grants(credits, now);
    if family != "codex" && !is_explicit {
        for grant in &mut grants {
            grant.applicable = false;
            if grant.unavailable_reason.is_none() {
                grant.unavailable_reason = Some("proxy must expose an explicit grant for this provider".into());
            }
        }
    }
    grants.into_iter().map(|g| (is_explicit, g)).collect()
}

// R48.9 + R49.9 + R50.9: strict antisymmetric total-order ranking across every field of
// `ResetGrant` (including full-precision `expires_at` and raw `cleared_windows`) so duplicate grant
// IDs or multiple grants per account always choose the same winner regardless of wire row order.
fn reset_grant_rank_cmp(a: &ResetGrant, b: &ResetGrant) -> std::cmp::Ordering {
    let mut a_windows = a.cleared_windows.clone();
    a_windows.sort();
    let mut b_windows = b.cleared_windows.clone();
    b_windows.sort();
    (
        a.applicable,
        a.available_count,
        a.expires_at.is_some(),
        std::cmp::Reverse(a.expires_at),
        std::cmp::Reverse(a.grant_id.as_str()),
        a.weekly_credit_back,
        a_windows.len(),
    )
        .cmp(&(
            b.applicable,
            b.available_count,
            b.expires_at.is_some(),
            std::cmp::Reverse(b.expires_at),
            std::cmp::Reverse(b.grant_id.as_str()),
            b.weekly_credit_back,
            b_windows.len(),
        ))
        .then_with(|| {
            (
                std::cmp::Reverse(a_windows),
                std::cmp::Reverse(&a.cleared_windows),
                a.scope.is_some(),
                std::cmp::Reverse(a.scope.as_deref()),
                a.unavailable_reason.is_none(),
                std::cmp::Reverse(a.unavailable_reason.as_deref()),
                a.checked_at,
            )
                .cmp(&(
                    std::cmp::Reverse(b_windows),
                    std::cmp::Reverse(&b.cleared_windows),
                    b.scope.is_some(),
                    std::cmp::Reverse(b.scope.as_deref()),
                    b.unavailable_reason.is_none(),
                    std::cmp::Reverse(b.unavailable_reason.as_deref()),
                    b.checked_at,
                ))
        })
}

fn reset_grant_ranks_higher(candidate: &ResetGrant, existing: &ResetGrant) -> bool {
    reset_grant_rank_cmp(candidate, existing) == std::cmp::Ordering::Greater
}

fn completed(receipt: Value) -> PortResult<ProviderDispatch> {
    Ok(ProviderDispatch::Completed { receipt })
}

fn rejected(status: u16, message: &'static str) -> PortError {
    PortError::Rejected { status, message: message.into() }
}

fn ambiguous(message: &'static str) -> PortError {
    PortError::Ambiguous(message.into())
}

async fn mutation_body(response: Response) -> PortResult<Value> {
    json_body(response, "proxy management update").await.map_err(|_| ambiguous("proxy applied status could not be read"))
}

fn family_has_multiple_lanes(family: &str) -> bool {
    ["claude", "codex", "antigravity", "opencode-go"].into_iter().filter(|lane| lane_belongs_to_provider(family, lane)).count() > 1
}

const REQUIRED_FULL_STARTER_KEYS: &[&str] = &[
    "enabled",
    "provider_id",
    "model_id",
    "stagger_mins",
    "mode",
    "lanes",
    "scopes",
    "scope_models",
    "opportunistic_grace_mins",
    "failure_backoff_mins",
    "touch_higher_tiers",
    "max_live_touch_body_bytes",
];

fn has_full_starter_keys(cfg: &serde_json::Map<String, Value>) -> bool {
    REQUIRED_FULL_STARTER_KEYS.iter().all(|key| cfg.contains_key(*key))
        && (cfg.contains_key("active_hours_start") || cfg.contains_key("active_start_hour_local"))
        && (cfg.contains_key("active_hours_end") || cfg.contains_key("active_end_hour_local"))
}

fn parse_routing_policy(body: Value) -> Result<(RoutingPolicy, Option<BTreeSet<ObservedPolicyField>>), String> {
    let Some(obj) = body.as_object() else {
        return Err("response did not contain a routing policy object".into());
    };
    let present: BTreeSet<ObservedPolicyField> = obj.keys().filter_map(|k| ObservedPolicyField::from_key(k)).collect();
    if present.is_empty() {
        return Err("response did not contain any routing policy fields".into());
    }
    let is_full = present.len() == ObservedPolicyField::ALL.len();
    let policy: RoutingPolicy = serde_json::from_value(body).map_err(|err| format!("invalid routing policy: {err}"))?;
    // A137: only mark full policy observed when every required field was present on the wire.
    Ok((policy, (!is_full).then_some(present)))
}

#[test]
fn parse_routing_policy_treats_legacy_policy_as_partial() {
    let mut body = json!(RoutingPolicy::default());
    assert!(parse_routing_policy(body.clone()).unwrap().1.is_none());
    body.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    let (_, mask) = parse_routing_policy(body).unwrap();
    let mask = mask.unwrap();
    assert!(mask.contains(&ObservedPolicyField::Strategy));
    assert!(!mask.contains(&ObservedPolicyField::WeeklyForecastRescue));
}

fn parse_applied_routing_policy(body: Value, context: &str) -> PortResult<(RoutingPolicy, Option<BTreeSet<ObservedPolicyField>>)> {
    parse_routing_policy(body).map_err(|err| PortError::Ambiguous(format!("{context}: {err}")))
}

fn policy_receipt_body(policy: &RoutingPolicy, observed_fields: Option<&BTreeSet<ObservedPolicyField>>, include_applied: bool) -> Value {
    let full_val = json!(policy.writable());
    let mut receipt = serde_json::Map::new();
    if include_applied {
        receipt.insert("applied".into(), json!(true));
    }
    if let Some(fields) = observed_fields {
        let mut subset = serde_json::Map::new();
        for field in fields {
            let key = field.key();
            if let Some(val) = full_val.get(key) {
                subset.insert(key.into(), val.clone());
            }
        }
        receipt.insert("policy".into(), Value::Object(subset));
        receipt.insert("observed_policy_fields".into(), json!(fields));
    } else {
        receipt.insert("policy".into(), full_val);
    }
    Value::Object(receipt)
}

fn parse_starter_config(body: &Value) -> Result<Option<RollingWindowStarterConfig>, String> {
    let Some(cfg) = body.get("config").and_then(Value::as_object) else {
        return Err("response did not contain a rolling starter config".into());
    };
    const KNOWN_KEYS: &[&str] = &[
        "enabled",
        "provider_id",
        "model_id",
        "stagger_mins",
        "active_hours_start",
        "active_start_hour_local",
        "active_hours_end",
        "active_end_hour_local",
        "mode",
        "lanes",
        "scopes",
        "scope_models",
        "opportunistic_grace_mins",
        "failure_backoff_mins",
        "touch_higher_tiers",
        "max_live_touch_body_bytes",
    ];
    if !KNOWN_KEYS.iter().any(|key| cfg.contains_key(*key)) {
        return Err("response did not contain any rolling starter config fields".into());
    }
    let parsed: RollingWindowStarterConfig =
        serde_json::from_value(Value::Object(cfg.clone())).map_err(|err| format!("invalid rolling starter config: {err}"))?;
    // A137: a sparse starter response missing required full fields cannot certify serde defaults.
    let is_full = has_full_starter_keys(cfg);
    Ok(is_full.then_some(parsed))
}

fn parse_applied_starter_body(body: Value, context: &str) -> PortResult<Value> {
    let config = parse_starter_config(&body)
        .map_err(|err| PortError::Ambiguous(format!("{context}: {err}")))?
        .ok_or_else(|| PortError::Ambiguous(format!("{context}: response returned a sparse rolling starter config")))?;
    Ok(json!({"applied": true, "config": config}))
}

fn config_family(family: &str) -> Option<&str> {
    match family {
        "claude" | "codex" | "gemini" | "vertex" | "gemini_interactions" | "xai" | "meta" | "openai_compat" => Some(family),
        _ => None,
    }
}

fn group_models(group: &Value) -> (Vec<String>, Vec<ModelAlias>) {
    let mut models = BTreeSet::new();
    let mut aliases = Vec::new();
    for model in rows(&group["models"]) {
        let Some(name) = str_field(&model["name"]).or_else(|| str_field(model)) else { continue };
        models.insert(name.to_owned());
        if let Some(alias) = str_field(&model["alias"]) {
            aliases.push(ModelAlias { alias: alias.into(), target_model_id: name.into() });
        }
    }
    (models.into_iter().collect(), aliases)
}

fn set_models(group: &mut Value, models: Vec<String>, aliases: Vec<ModelAlias>) {
    let mut entries: BTreeMap<(String, Option<String>), Value> = BTreeMap::new();
    for raw in rows(&group["models"]) {
        if let Some(name) = str_field(&raw["name"]) {
            entries.insert((name.into(), str_field(&raw["alias"]).map(str::to_owned)), raw.clone());
        }
    }
    let model_names: BTreeSet<_> = models.into_iter().chain(aliases.iter().map(|a| a.target_model_id.clone())).collect();
    let mut next = Vec::new();
    for name in model_names {
        let mut found = false;
        for alias in aliases.iter().filter(|alias| alias.target_model_id == name) {
            found = true;
            next.push(
                entries.remove(&(name.clone(), Some(alias.alias.clone()))).unwrap_or_else(|| json!({"name": name, "alias": alias.alias})),
            );
        }
        if !found {
            next.push(entries.remove(&(name.clone(), None)).unwrap_or_else(|| json!({"name": name})));
        }
    }
    group["models"] = json!(next);
}

fn set_identity(group: &mut Value, mode: RequestIdentityMode) {
    if let Some(keys) = group["keys"].as_array_mut() {
        for key in keys.iter_mut().filter_map(Value::as_object_mut) {
            key.remove("fingerprint-profile");
            let mode = if mode == RequestIdentityMode::AutoClient { "auto" } else { "uncloak" };
            if let Some(cloak) = key.get_mut("cloak").and_then(Value::as_object_mut) {
                cloak.insert("mode".into(), json!(mode));
            } else {
                key.insert("cloak".into(), json!({"mode": mode}));
            }
        }
    }
}

fn is_unsupported_route(err: &PortError) -> bool {
    matches!(err, PortError::Rejected { status: 404 | 405 | 501, .. })
}

fn validate_usage_rows_for_id(matching_usage: &[&Value]) -> PortResult<()> {
    let mut expected_flags: Option<(bool, bool)> = None;
    let mut seen_auth_index: Option<&str> = None;
    let mut seen_pref: Option<bool> = None;
    for row in matching_usage {
        let flags = (row["disabled"].as_bool() == Some(true), row["api_key"].is_object());
        if let Some(prev) = expected_flags {
            if prev != flags {
                return Err(rejected(409, "ambiguous or conflicting account identity"));
            }
        } else {
            expected_flags = Some(flags);
        }
        // R49.7: reject distinct supplied `auth_index` values, not an omission (`None`) on one
        // compatible usage row when another row or `/credentials` supplies the confirmed index.
        if let Some(idx) = str_field(&row["auth_index"]) {
            if let Some(prev_idx) = seen_auth_index
                && prev_idx != idx
            {
                return Err(rejected(409, "ambiguous or conflicting account identity"));
            }
            seen_auth_index = Some(idx);
        }
        if let Some(pref) = row["preferred"].as_bool() {
            if let Some(prev_pref) = seen_pref
                && prev_pref != pref
            {
                return Err(rejected(409, "ambiguous or conflicting account identity"));
            }
            seen_pref = Some(pref);
        }
    }
    Ok(())
}

/// R47.5: split native proxy 4-part `hub_id_for(host, user)` format `<prefix>:<host>:<user>:<id>`
/// into `(prefix, id)` when all four components are non-empty.
fn split_native_hub_id(selector: &str) -> Option<(&str, &str)> {
    let mut parts = selector.splitn(4, ':');
    let prefix = parts.next().filter(|s| !s.is_empty())?;
    let host = parts.next().filter(|s| !s.is_empty())?;
    let user = parts.next().filter(|s| !s.is_empty())?;
    let wire_id = parts.next().filter(|s| !s.is_empty())?;
    if host.contains(':') || user.contains(':') {
        return None;
    }
    Some((prefix, wire_id))
}

fn row_canonical_id(raw: &Value) -> Option<&str> {
    str_field(&raw["id"]).or_else(|| str_field(&raw["name"]))
}

fn row_extra_selectors(raw: &Value) -> impl Iterator<Item = &str> {
    [str_field(&raw["enrollment"]), str_field(&raw["provenance_enrollment"]), str_field(&raw["hub_id"])].into_iter().flatten()
}

fn row_matches_candidate(raw: &Value, candidate: &str) -> bool {
    str_field(&raw["auth_index"]) == Some(candidate)
        || row_canonical_id(raw) == Some(candidate)
        || row_extra_selectors(raw).any(|s| s == candidate)
}

/// R56.5: native proxy `Account::hub_id()` short-alias prefix (`Lane::family()`).
/// Codex and OpenCode-Go both use `"opencode"`, never `"codex"` or `"openai"`.
fn row_native_short_alias_prefix(raw: &Value) -> Option<&'static str> {
    let lane = str_field(&raw["lane"]).and_then(canonical_routing_lane).or_else(|| {
        match str_field(&raw["provider"]).or_else(|| str_field(&raw["type"]))? {
            "codex" | "openai" | "openai_compat" => Some("codex"),
            "opencode-go" | "opencode" | "go" => Some("opencode-go"),
            "claude" | "anthropic" => Some("claude"),
            "antigravity" | "google" | "gemini" => Some("antigravity"),
            _ => None,
        }
    })?;
    match lane {
        "codex" | "opencode-go" => Some("opencode"),
        "claude" => Some("claude"),
        "antigravity" => Some("antigravity"),
        _ => None,
    }
}

/// R46.1 + R55.7 + R56.5: verify an outbound wire `auth_index` does not collide with any selector
/// accepted by native proxy `Pool::find` (exact ID, auth_index, enrollment, hub_id, or native
/// short alias `{lane.family()}:{id}`) on a different account row. Host-qualified 4-part selectors
/// are compared strictly by exact `hub_id` match (never suffix guessing).
fn auth_index_collides_with_other_row(wire_id: &str, index: &str, usage: Option<&Value>, files: Option<&Value>) -> bool {
    let all_rows =
        usage.into_iter().flat_map(|u| rows(&u["credentials"]).iter()).chain(files.into_iter().flat_map(|f| rows(&f["files"]).iter()));
    for row in all_rows {
        let other_id = row_canonical_id(row);
        if other_id == Some(wire_id) {
            continue;
        }
        if row_matches_candidate(row, index) {
            return true;
        }
        if let Some(oid) = other_id
            && let Some((prefix, rest)) = index.split_once(':')
            && rest == oid
            && row_native_short_alias_prefix(row) == Some(prefix)
        {
            return true;
        }
    }
    false
}

fn explicit_lane_present(raw: &Value) -> bool {
    raw.get("lane").is_some_and(|v| !v.is_null())
}

fn wire_lane(raw: &Value) -> Option<&'static str> {
    if raw.get("lane").is_some_and(Value::is_null) {
        return None;
    }
    if explicit_lane_present(raw) {
        return str_field(&raw["lane"]).and_then(canonical_routing_lane);
    }
    match str_field(&raw["provider"]).or_else(|| str_field(&raw["type"]))? {
        "codex" | "openai" | "openai_compat" => Some("codex"),
        "opencode-go" | "go" => Some("opencode-go"),
        "claude" | "anthropic" => Some("claude"),
        "antigravity" | "google" | "gemini" => Some("antigravity"),
        _ => None,
    }
}

fn read_account(account: &mut ModelAccount, raw: &Value, quota_row: bool, now: DateTime<Utc>) {
    if raw.get("lane").is_some_and(Value::is_null) {
        account.lane = None;
        account.lane_observed = true;
    } else if let Some(lane) = wire_lane(raw)
        && (explicit_lane_present(raw) || !(account.lane_observed && account.lane.is_none()))
    {
        account.lane = Some(lane.into());
        account.lane_observed = true;
    }
    if let Some(label) = str_field(&raw["label"]) {
        account.display_name = label.into();
    }
    if let Some(email) = str_field(&raw["email"]) {
        account.masked_email = Some(mask_email(email));
    }
    if let Some(note) = str_field(&raw["note"]) {
        account.note = Some(note.into());
    }
    if let Some(disabled) = raw["disabled"].as_bool() {
        account.enabled = !disabled;
    }
    if let Some(priority) = raw["priority"].as_i64().and_then(|n| i32::try_from(n).ok()) {
        account.priority = priority;
    }
    if let Some(weight) = uint(&raw["weight"]) {
        account.weight = weight;
    }
    if let Some(last_used_at) = iso(&raw["last_used_at"]) {
        account.last_used_at = Some(last_used_at);
    }
    if let Some(error) = raw.get("last_error") {
        let parsed = serde_json::from_value::<AccountError>(error.clone()).ok().map(AccountError::sanitized);
        if parsed.is_some() || error.is_null() {
            account.last_error = parsed;
            account.last_error_observed = true;
        }
    }
    let legacy_error = account.last_error.is_none()
        && match raw["status"].as_str() {
            Some("error" | "unavailable") => true,
            None if raw.get("last_error").is_none() => account.enrollment_state == EnrollmentState::Error,
            _ => false,
        };
    account.status_message =
        account.last_error.as_ref().map(AccountError::summary).or_else(|| legacy_error.then(|| "proxy reports a credential error".into()));
    account.enrollment_state = if legacy_error { EnrollmentState::Error } else { EnrollmentState::Deployed };
    if let Some(multiplier) = [raw.pointer("/plan/multiplier"), raw.get("tier_multiplier")]
        .into_iter()
        .flatten()
        .filter_map(Value::as_f64)
        .find(|value| value.is_finite() && *value > 0.0)
    {
        // R51.8: merge conflicting positive `tier_multiplier` values deterministically across
        // compatible usage rows (conservative lower bound) instead of last-row-wins.
        account.tier_multiplier = Some(account.tier_multiplier.map_or(multiplier, |prev| prev.min(multiplier)));
    }
    if quota_row {
        let row_plan = str_field(&raw["plan"]["label"]).or_else(|| str_field(&raw["plan"]["tier"])).map(str::to_owned);
        account.plan = match (account.plan.take(), row_plan) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let Some(pref) = raw["preferred"].as_bool() {
            account.is_preferred = pref;
            account.is_preferred_observed = true;
        }
        account.is_next_pick |= raw["next_pick"].as_bool() == Some(true);
        let row_cooldown = iso(&raw["cooldown_until"]);
        account.cooldown_until = match (account.cooldown_until, row_cooldown) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        let row_obs = iso(&raw["observed_at"]);
        account.last_observed_at = match (account.last_observed_at, row_obs) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        if account.last_observed_at.is_some() && !legacy_error {
            account.enrollment_state = EnrollmentState::Verified;
        }
        account.success_count = account.success_count.max(raw["api_key"]["success"].as_u64().unwrap_or_default());
        account.failure_count = account.failure_count.max(raw["api_key"]["failed"].as_u64().unwrap_or_default());
        // R50.8: merge quota windows across compatible duplicate usage rows deterministically
        // instead of letting the last row overwrite windows reported only on an earlier row.
        let incoming_windows: Vec<QuotaWindow> =
            rows(&raw["windows"]).iter().filter_map(|window| read_window(window, row_obs, now)).collect();
        merge_quota_windows(&mut account.windows, incoming_windows);
        if let Ok(starter) = serde_json::from_value(raw["rolling_starter"].clone()) {
            account.rolling_starter = Some(starter);
        }
        account.reset_grant = reset_grants(&raw["reset_credits"], now).into_iter().max_by(reset_grant_rank_cmp);
        if raw["api_key"].is_object() {
            for cap in [
                ProviderCapability::RefreshQuota,
                ProviderCapability::RefreshGrants,
                ProviderCapability::ClaimResetGrant,
                ProviderCapability::StartRollingWindow,
                ProviderCapability::TriggerRollingStart,
                ProviderCapability::RenewLogin,
                ProviderCapability::RemoveLogin,
                ProviderCapability::SetEnabled,
                ProviderCapability::SetNote,
                ProviderCapability::SetPriority,
                ProviderCapability::SetWeight,
                ProviderCapability::SetCapacity,
            ] {
                account.capabilities.remove(&cap);
            }
        }
    }
    account.status = AccountStatus::resolve_with_error(
        account.enabled,
        account.cooldown_until,
        now,
        account.is_next_pick,
        legacy_error,
        account.last_error.as_ref(),
    );
}

fn quota_scope_field(raw: &Value) -> Option<&str> {
    raw.as_str().map(trim_quota_scope).filter(|s| !s.is_empty())
}

fn read_window(raw: &Value, account_time: Option<DateTime<Utc>>, now: DateTime<Utc>) -> Option<QuotaWindow> {
    let key = str_field(&raw["key"])?;
    let scope_model = quota_scope_field(&raw["scope_model"]).or_else(|| quota_scope_field(&raw["model"])).map(str::to_owned);
    let explicit_kind = serde_json::from_value::<QuotaWindowKind>(raw["kind"].clone()).ok();
    let explicit_unit = serde_json::from_value::<QuotaUnit>(raw["unit"].clone()).ok();
    let is_model_scoped =
        scope_model.is_some() || explicit_kind == Some(QuotaWindowKind::ModelScoped) || raw["scoped"].as_bool() == Some(true);
    // R56.6: never substitute `key` into a blank label on a label-scoped (`scoped: true`, no
    // `scope_model`) window, which would change `quota_scope_key` from `""` to `~L:<key>`.
    let label = quota_scope_field(&raw["label"]).unwrap_or(if is_model_scoped && scope_model.is_none() { "" } else { key });
    let raw_used = raw["used_percent"].as_f64().filter(|v| v.is_finite());
    let raw_remaining = raw["remaining_percent"].as_f64().filter(|v| v.is_finite()).map(|r| r.clamp(0.0, 100.0));
    let mut window = percent_window(key, label, raw_used, now);
    if let Some(rem) = raw_remaining {
        window.remaining_percent = Some(rem);
    }
    window.unit = explicit_unit.unwrap_or(QuotaUnit::Percent);
    window.used_amount = raw["used_amount"].as_f64().filter(|v| v.is_finite());
    window.limit_amount = raw["limit_amount"].as_f64().filter(|v| v.is_finite());
    window.currency = str_field(&raw["currency"]).map(str::to_owned);
    window.scope_model = scope_model;
    window.observed_at = iso(&raw["observed_at"]).or(account_time);
    window.stale = raw["stale"].as_bool() == Some(true);
    // R59.13: preserve remaining-only percent windows as measured rather than unavailable.
    let has_measurement = window.used_percent.is_some()
        || window.remaining_percent.is_some()
        || window.used_amount.is_some()
        || window.limit_amount.is_some();
    if window.stale && has_measurement {
        window.observation_state = QuotaObservationState::StaleLastGood;
    } else if has_measurement {
        window.observation_state = QuotaObservationState::Measured;
    } else if window.observed_at.is_none() {
        window.observation_state = QuotaObservationState::NeverObserved;
    } else {
        window.observation_state = QuotaObservationState::Unavailable;
    }
    window.resets_at = iso(&raw["resets_at"]);
    window.window_duration_mins = uint(&raw["duration_seconds"]).filter(|n| *n >= 60).map(|n| n / 60);
    window.cadence = match raw["reset_cadence"].as_str() {
        Some("on_use") => ResetCadence::RollingOnUse,
        Some("fixed") => ResetCadence::Fixed,
        _ => ResetCadence::Unknown,
    };
    // R58.13: preserve explicit `kind` when supplied by the proxy (e.g. `spend` for Claude extra
    // usage); fall back to scoped/duration inference for legacy proxy payloads.
    window.kind = explicit_kind.unwrap_or_else(|| {
        if window.scope_model.is_some() || raw["scoped"].as_bool() == Some(true) {
            QuotaWindowKind::ModelScoped
        } else {
            match window.window_duration_mins {
                Some(300) => QuotaWindowKind::Session,
                Some(1440) => QuotaWindowKind::Daily,
                Some(10080) => QuotaWindowKind::Weekly,
                _ => QuotaWindowKind::Custom,
            }
        }
    });
    window.status = match raw["status"].as_str() {
        Some("allowed") => QuotaStatus::Allowed,
        Some("warning" | "allowed_warning") => QuotaStatus::Warning,
        Some("rejected") => QuotaStatus::Rejected,
        _ => QuotaStatus::Unknown,
    };
    Some(window)
}

fn any_row_matches_candidate_outside_family(candidate: &str, target_family: &str, usage: Option<&Value>, files: Option<&Value>) -> bool {
    if candidate.is_empty() {
        return false;
    }
    usage.into_iter().flat_map(|u| rows(&u["credentials"]).iter()).chain(files.into_iter().flat_map(|f| rows(&f["files"]).iter())).any(
        |row| {
            row_matches_candidate(row, candidate)
                && (!row_matches_family(target_family, row) || row_lane_conflicts_with_family(target_family, row))
        },
    )
}

fn discovered(provider: &ProviderDescriptor, id: &str, label: Option<&str>, group_id: Option<&str>, at: DateTime<Utc>) -> DiscoveredModel {
    DiscoveredModel {
        id: id.into(),
        display_name: label.map(str::to_owned),
        family: Some(provider.family.clone()),
        provider_id: provider.id.clone(),
        group_id: group_id.map(str::to_owned),
        context_window: None,
        supports_thinking: None,
        discovered_at: Some(at),
    }
}

fn read_logs(body: &Value) -> Vec<ProxyLogEntry> {
    rows(&body["lines"])
        .iter()
        .filter_map(|line| {
            let line = line.as_str()?;
            // Free-form proxy output can contain credentials and captured request bodies.
            // Keep only metadata from the log envelope, not arbitrary message text.
            let time = line.split_once(']')?.0.strip_prefix('[')?;
            let at =
                time.parse().ok().or_else(|| chrono::NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S").ok().map(|t| t.and_utc()))?;
            let level = line
                .split('[')
                .skip(2)
                .take(2)
                .filter_map(|part| part.split_once(']').map(|(s, _)| s.trim()))
                .find(|s| ["error", "warn", "warning", "info", "debug", "trace"].contains(s))
                .unwrap_or("info");
            Some(ProxyLogEntry { at, stream: "proxy".into(), level: level.into(), message: "Proxy log entry (message omitted)".into() })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_payload_preserves_structured_account_error_and_can_clear_it() {
        let at = Utc::now();
        let d = descriptor("test", "Test", "claude", AdapterMode::Live);
        let mut a = account(&d, "primary", "Primary");
        let failure =
            json!({"kind":"auth_expired","source":"oauth_refresh","message":"Sign in again","occurred_at":at,"consecutive_count":2});
        read_account(&mut a, &json!({"status":"error","last_error":failure}), false, at);
        read_account(&mut a, &json!({"next_pick":true}), true, at);
        assert_eq!(a.status, AccountStatus::Error);
        assert_eq!(a.last_error.as_ref().unwrap().kind, AccountErrorKind::AuthExpired);
        assert_eq!(a.status_message.as_deref(), Some("Authentication expired: Sign in again"));
        read_account(&mut a, &json!({"next_pick":true,"observed_at":at,"last_error":null}), true, at);
        assert!(a.last_error.is_none());
        assert!(a.last_error_observed);
        assert!(a.status_message.is_none());
        assert_eq!(a.status, AccountStatus::NextPick);
    }

    #[test]
    fn explicit_null_lane_overrides_provider_inference_and_survives_quota_row() {
        let at = Utc::now();
        let d = descriptor("opencode", "OpenCode", "opencode", AdapterMode::Live);
        let mut a = account(&d, "c1", "C1");
        read_account(&mut a, &json!({"id": "c1", "provider": "codex", "lane": null}), false, at);
        assert_eq!(a.lane, None, "A310: explicit lane:null must not infer codex from provider");
        assert!(a.lane_observed, "A310: explicit lane:null must mark lane_observed=true");
        // Follow-up quota row omitting `lane` must not clobber explicit null clear:
        read_account(&mut a, &json!({"id": "c1", "provider": "codex", "observed_at": at}), true, at);
        assert_eq!(a.lane, None);
        assert!(a.lane_observed);

        let mut b = account(&d, "c2", "C2");
        read_account(&mut b, &json!({"id": "c2", "provider": "codex"}), false, at);
        assert_eq!(b.lane.as_deref(), Some("codex"));
        assert!(b.lane_observed);
    }
}
