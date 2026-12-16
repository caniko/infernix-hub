//! A local, single-use authorization. Never infer permission to spend from Hub
//! observations, cached quota percentages, proxy cooldowns or HTTP 429s.
use std::{
    env,
    fs::{self, File},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::PathBuf,
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use clap::Subcommand;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::collect::{Proxy, local_client, session_uid};

#[derive(Subcommand)]
pub(crate) enum Action {
    /// Authorize one saved credit for this week's limit. The local proxy timer runs `check` every two minutes.
    Arm {
        /// Exact Codex credential ID from the local Fleetix agent proxy.
        #[arg(long)]
        account: String,
    },
    /// Show the current authorization or the outcome of the last attempt.
    Status,
    /// Withdraw the pending authorization without redeeming a credit.
    Cancel,
    /// Check OpenAI now and redeem only if the armed weekly window is blocked.
    Check,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Armed,
    Cancelled,
    Expired,
    AccountChanged,
    WindowChanged,
    CreditChanged,
    Attempted,
    Reset,
    AlreadyRedeemed,
    NoCredit,
    NothingToReset,
}

#[derive(Serialize, Deserialize)]
struct Authorization {
    account: String,
    account_id: String,
    user_id: String,
    weekly_end: DateTime<Utc>,
    credit: Credit,
    status: Status,
}

#[derive(Serialize, Deserialize, PartialEq)]
struct Credit {
    id: String,
    expires_at: DateTime<Utc>,
}

fn text(value: &Value) -> Result<&str> {
    value.as_str().filter(|s| !s.trim().is_empty()).context("missing OpenAI identifier")
}

fn credit(list: &Value, now: DateTime<Utc>) -> Result<Option<Credit>> {
    let rows = list["credits"].as_array().context("missing OpenAI credits")?;
    let mut available = rows.iter().filter(|r| r["status"] == "available");
    let Some(row) = available.next() else { return Ok(None) };
    if list["available_count"] != 1
        || available.next().is_some()
        || row["reset_type"] != "codex_rate_limits"
        || row["is_supported_by_plan"] != true
        || !row["redeem_started_at"].is_null()
        || !row["redeemed_at"].is_null()
    {
        return Ok(None);
    }
    let expires_at = text(&row["expires_at"])?.parse()?;
    let id = text(&row["id"])?;
    Ok((expires_at > now).then(|| Credit { id: id.into(), expires_at }))
}

struct Reading {
    end: DateTime<Utc>,
    blocked: bool,
}

fn weekly(usage: &Value) -> Result<Reading> {
    let rate = &usage["rate_limit"];
    let mut weekly = None;
    let mut other_open = true;
    for window in [&rate["primary_window"], &rate["secondary_window"]].into_iter().filter(|w| !w.is_null()) {
        let seconds = window["limit_window_seconds"].as_i64().context("missing OpenAI window duration")?;
        let used = window["used_percent"].as_f64().context("missing OpenAI utilization")?;
        ensure!(seconds > 0 && (0.0..=100.0).contains(&used), "invalid OpenAI window");
        if seconds == 604800 {
            ensure!(weekly.is_none(), "ambiguous weekly quota");
            let end = window["reset_at"].as_i64().and_then(|t| DateTime::from_timestamp(t, 0)).context("invalid weekly reset time")?;
            weekly = Some((end, used));
        } else {
            other_open &= used < 100.0;
        }
    }
    let (end, used) = weekly.context("no weekly OpenAI quota")?;
    // allowed/limit_reached describe the entire chat meter, not a particular
    // window. A full short window makes a weekly denial ambiguous.
    let grants = &usage["rate_limit_reset_credits"];
    let blocked = rate["allowed"] == false
        && rate["limit_reached"] == true
        && used == 100.0
        && other_open
        && grants["available_count"] == 1
        && grants["applicable_available_count"] == 1;
    Ok(Reading { end, blocked })
}

// The proxy validates ChatGPT-Account-Id against the chosen credential on
// every request, including consume. The CLI never handles the OAuth token.
struct Codex<'a> {
    proxy: &'a Proxy,
    account: &'a str,
    account_id: &'a str,
}

impl Codex<'_> {
    async fn wham(&self, path: &str, data: Option<Value>) -> Result<Value> {
        let request = json!({
            "auth_index": self.account, "method": if data.is_some() { "POST" } else { "GET" },
            "url": format!("https://chatgpt.com/backend-api/wham/{path}"),
            "header": {"Authorization":"Bearer $TOKEN$", "ChatGPT-Account-Id": self.account_id, "Content-Type":"application/json"},
            "data": data.map(|v| v.to_string()),
        });
        let result = self.proxy.request(Method::POST, "/v0/management/api-call", Some(request)).await?;
        ensure!(result["status_code"] == 200, "OpenAI did not return a successful response");
        serde_json::from_str(result["body"].as_str().context("missing OpenAI response")?).context("invalid OpenAI response")
    }

    async fn credit(&self) -> Result<Option<Credit>> {
        credit(&self.wham("rate-limit-reset-credits", None).await?, Utc::now())
    }
}

impl Authorization {
    async fn arm(proxy: &Proxy, account: String) -> Result<Self> {
        let inventory = proxy.request(Method::GET, "usage/windows", None).await?;
        let mut rows = inventory["credentials"].as_array().context("missing proxy inventory")?.iter().filter(|r| r["id"] == account);
        let row = rows.next().context("unknown local proxy account")?;
        ensure!(rows.next().is_none() && row["provider"] == "codex" && row["disabled"] == false, "expected one enabled Codex account");
        let account_id = text(&row["id_token"]["chatgpt_account_id"])?;
        let codex = Codex { proxy, account: &account, account_id };
        let usage = codex.wham("usage", None).await?;
        ensure!(usage["account_id"] == account_id, "OpenAI account mismatch");
        let user_id = text(&usage["user_id"])?;
        let weekly_end = weekly(&usage)?.end;
        let credit = codex.credit().await?.context("expected exactly one available, supported Codex reset")?;
        ensure!(weekly_end > Utc::now() && weekly_end <= Utc::now() + TimeDelta::weeks(1), "not a current weekly window");
        Ok(Self { account, account_id: account_id.into(), user_id: user_id.into(), weekly_end, credit, status: Status::Armed })
    }

    fn decision(&self, usage: &Value, now: DateTime<Utc>) -> Result<Status> {
        ensure!(self.status == Status::Armed, "no pending authorization");
        if usage["account_id"] != self.account_id || usage["user_id"] != self.user_id {
            return Ok(Status::AccountChanged);
        }
        let reading = weekly(usage)?;
        // OpenAI's second-resolution reset time can move by one second
        // between reads. Never extend the deadline stored at activation.
        if (reading.end - self.weekly_end).abs() > TimeDelta::seconds(1) {
            return Ok(Status::WindowChanged);
        }
        if self.deadline().min(reading.end) <= now + TimeDelta::seconds(20) {
            return Ok(Status::Expired);
        }
        Ok(if reading.blocked { Status::Attempted } else { Status::Armed })
    }

    fn deadline(&self) -> DateTime<Utc> {
        self.weekly_end.min(self.credit.expires_at)
    }

    fn fresh_for_dispatch(&self, requested: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        let timeout = TimeDelta::seconds(20);
        requested <= now && now - requested < timeout && now + timeout + TimeDelta::seconds(1) < self.deadline()
    }

    async fn check(&mut self, store: &Store, proxy: &Proxy) -> Result<()> {
        let codex = Codex { proxy, account: &self.account, account_id: &self.account_id };
        let usage = codex.wham("usage", None).await?;
        let mut decision = self.decision(&usage, Utc::now())?;
        let mut requested = Utc::now();
        if decision == Status::Attempted {
            // Recheck the binding and obtain a fresh denial directly before spending.
            decision = if codex.credit().await?.as_ref() == Some(&self.credit) {
                requested = Utc::now();
                self.decision(&codex.wham("usage", None).await?, Utc::now())?
            } else {
                Status::CreditChanged
            };
        }
        if decision == Status::Armed {
            return Ok(());
        }
        // Persist the terminal fence *before* dispatch. A crash, timeout or
        // unknown response must never make this authorization retryable.
        self.status = decision;
        store.save(self)?;
        if self.status == Status::Attempted {
            let body = json!({"credit_id":self.credit.id, "account_id":self.account_id, "redeem_request_id":Uuid::new_v4()});
            // A suspend or slow fsync can outlive either the evidence or the window.
            if !self.fresh_for_dispatch(requested, Utc::now()) {
                self.status = Status::Expired;
                return store.save(self);
            }
            let response = codex.wham("rate-limit-reset-credits/consume", Some(body)).await?;
            self.status = match response["code"].as_str() {
                Some("reset") => Status::Reset,
                Some("already_redeemed") => Status::AlreadyRedeemed,
                Some("nothing_to_reset") => Status::NothingToReset,
                Some("no_credit") => Status::NoCredit,
                _ => bail!("unknown redemption outcome; automatic retries disabled"),
            };
            store.save(self)?;
            if matches!(self.status, Status::Reset | Status::AlreadyRedeemed) {
                let refreshed = proxy
                    .request(Method::POST, "usage/refresh", Some(json!({"account_id":self.account})))
                    .await
                    .context("refresh after redemption")?;
                ensure!(refreshed["errors"].as_object().is_some_and(|errors| errors.is_empty()), "reset recorded but proxy refresh failed");
            }
        }
        Ok(())
    }
}

struct Store {
    dir: File,
    path: PathBuf,
}

impl Store {
    fn open(root: PathBuf, uid: u32) -> Result<Self> {
        let path = root.join("fleetix-hub/codex-reset");
        fs::DirBuilder::new().recursive(true).mode(0o700).create(&path)?;
        let dir = File::open(&path)?;
        let meta = dir.metadata()?;
        ensure!(meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0, "expected a private reset directory");
        dir.try_lock().context("another Codex reset command is running")?;
        Ok(Self { dir, path: path.join("once.json") })
    }

    fn save(&self, auth: &Authorization) -> Result<()> {
        let tmp = self.path.with_extension(Uuid::new_v4().to_string());
        let mut file = File::options().create_new(true).write(true).mode(0o600).open(&tmp)?;
        file.write_all(&serde_json::to_vec(auth)?)?;
        file.sync_all()?;
        fs::rename(tmp, &self.path)?;
        self.dir.sync_all()?;
        Ok(())
    }

    fn load(&self) -> Result<Option<Authorization>> {
        match fs::read(&self.path) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

fn xdg(var: &str, fallback: &str) -> Result<PathBuf> {
    if let Some(path) = env::var_os(var).map(PathBuf::from).filter(|p| p.is_absolute()) {
        return Ok(path);
    }
    Ok(PathBuf::from(env::var_os("HOME").context("HOME is required")?).join(fallback))
}

pub(crate) async fn run(command: Action) -> Result<()> {
    let uid = session_uid()?;
    let store = Store::open(xdg("XDG_STATE_HOME", ".local/state")?, uid)?;
    let proxy = || {
        let url = env::var("HUB_PROXY_URL").unwrap_or_else(|_| "http://127.0.0.1:8317".into());
        let key = match env::var_os("HUB_PROXY_MANAGEMENT_KEY_FILE") {
            Some(path) => path.into(),
            None => xdg("XDG_DATA_HOME", ".local/share")?.join("fleetix-agent-proxy/management-key"),
        };
        Proxy::open(local_client()?, &url, &key, uid)
    };
    let mut current = store.load()?;
    if let Some(auth) = current.as_mut().filter(|a| a.status == Status::Armed && a.deadline() <= Utc::now()) {
        auth.status = Status::Expired;
        store.save(auth)?;
    }
    let armed = current.as_mut().filter(|a| a.status == Status::Armed);
    match command {
        Action::Arm { account } => {
            ensure!(armed.is_none(), "a reset is already armed; cancel it first");
            let auth = Authorization::arm(&proxy()?, account).await?;
            ensure!(
                !current.is_some_and(|a| a.status == Status::Attempted && a.credit.id == auth.credit.id),
                "previous outcome unknown; do not retry this credit"
            );
            store.save(&auth)?;
            current = Some(auth);
        }
        Action::Cancel => {
            let auth = armed.context("no pending reset to cancel")?;
            auth.status = Status::Cancelled;
            store.save(auth)?;
        }
        Action::Check => {
            let Some(auth) = armed else { return Ok(()) };
            auth.check(&store, &proxy()?).await?;
        }
        Action::Status => {}
    }
    crate::print(match current {
        Some(a) => json!({"account":a.account, "status":a.status, "weekly_end":a.weekly_end, "credit_expires":a.credit.expires_at}),
        None => json!({"status":"off"}),
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn denied() -> Value {
        json!({
            "account_id":"a", "user_id":"u",
            "rate_limit":{"allowed":false,"limit_reached":true,
                "primary_window":{"used_percent":100,"limit_window_seconds":604800,"reset_at":1800000000}},
            "rate_limit_reset_credits":{"available_count":1,"applicable_available_count":1}
        })
    }

    #[test]
    fn requires_explicit_weekly_denial_and_a_usable_reset() {
        let mut usage = denied();
        assert!(weekly(&usage).unwrap().blocked);
        for (allowed, reached) in
            [(json!(true), json!(false)), (json!(true), json!(true)), (json!(false), Value::Null), (Value::Null, json!(true))]
        {
            usage["rate_limit"]["allowed"] = allowed;
            usage["rate_limit"]["limit_reached"] = reached;
            assert!(!weekly(&usage).unwrap().blocked);
        }
        let mut usage = denied();
        usage["rate_limit_reset_credits"]["applicable_available_count"] = json!(0);
        assert!(!weekly(&usage).unwrap().blocked);
        assert!(weekly(&json!({"error":{"code":"rate_limit_exceeded"}})).is_err());
    }

    #[test]
    fn a_short_window_denial_cannot_spend_the_weekly_reset() {
        let mut usage = denied();
        usage["rate_limit"]["secondary_window"] = usage["rate_limit"]["primary_window"].take();
        usage["rate_limit"]["primary_window"] = json!({"limit_window_seconds":18000,"used_percent":100});
        assert!(!weekly(&usage).unwrap().blocked);
        usage["rate_limit"]["secondary_window"]["used_percent"] = json!(99);
        assert!(!weekly(&usage).unwrap().blocked);
        usage["rate_limit"]["primary_window"]["used_percent"] = json!(70);
        usage["rate_limit"]["secondary_window"]["used_percent"] = json!(100);
        assert!(weekly(&usage).unwrap().blocked);
    }

    #[test]
    fn a_denial_cannot_transfer_to_another_user_window_or_activation() {
        let end = weekly(&denied()).unwrap().end;
        let now = end - TimeDelta::days(1);
        let mut auth = Authorization {
            account: "local".into(),
            account_id: "a".into(),
            user_id: "u".into(),
            weekly_end: end,
            credit: Credit { id: "c".into(), expires_at: end },
            status: Status::Armed,
        };
        assert_eq!(auth.decision(&denied(), now).unwrap(), Status::Attempted);
        assert!(auth.fresh_for_dispatch(now, now + TimeDelta::seconds(1)));
        assert!(!auth.fresh_for_dispatch(now, now + TimeDelta::minutes(1)));
        assert!(!auth.fresh_for_dispatch(end - TimeDelta::seconds(21), end - TimeDelta::seconds(19)));
        assert!(!auth.fresh_for_dispatch(now, end));
        for key in ["user_id", "account_id"] {
            let mut other = denied();
            other[key] = json!("other");
            assert_eq!(auth.decision(&other, now).unwrap(), Status::AccountChanged);
        }
        let mut other = denied();
        for offset in [-1, 1] {
            other["rate_limit"]["primary_window"]["reset_at"] = json!(end.timestamp() + offset);
            assert_eq!(auth.decision(&other, now).unwrap(), Status::Attempted);
        }
        other["rate_limit"]["primary_window"]["reset_at"] = json!(end.timestamp() + 604800);
        assert_eq!(auth.decision(&other, now).unwrap(), Status::WindowChanged);
        assert_eq!(auth.decision(&denied(), end).unwrap(), Status::Expired);
        auth.credit.expires_at = now;
        assert_eq!(auth.decision(&denied(), now).unwrap(), Status::Expired);
        auth.credit.expires_at = end;
        for status in [Status::Cancelled, Status::Attempted, Status::Reset] {
            auth.status = status;
            assert!(auth.decision(&denied(), now).is_err());
        }
    }

    #[test]
    fn refuses_ambiguous_expired_or_in_flight_credits() {
        let now = weekly(&denied()).unwrap().end;
        let row = json!({"id":"c","status":"available","reset_type":"codex_rate_limits","is_supported_by_plan":true,"expires_at":now+TimeDelta::hours(1)});
        let mut list = json!({"available_count":1,"credits":[row]});
        assert_eq!(credit(&list, now).unwrap().unwrap().id, "c");
        assert!(credit(&list, now + TimeDelta::hours(1)).unwrap().is_none());
        list["credits"][0]["redeem_started_at"] = json!(now);
        assert!(credit(&list, now).unwrap().is_none());
        list["credits"] = json!([row, row]);
        assert!(credit(&list, now).unwrap().is_none());
    }
}
