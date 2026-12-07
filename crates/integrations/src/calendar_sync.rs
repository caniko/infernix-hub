//! Snapshot ingestion for iCalendar, CalDAV and Google Calendar.

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Days, Duration, NaiveDate, NaiveDateTime, Offset, TimeZone, Utc};
use chrono_tz::{GapInfo, Tz};
use contracts::CalendarEventIn;
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::{borrow::Cow, io};
use tokio::io::AsyncReadExt;

const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_EVENTS: usize = 20_000;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn text(value: &str) -> String {
    let mut output = String::new();
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            output.push(ch);
            continue;
        }
        match chars.next() {
            Some('n' | 'N') => output.push('\n'),
            Some(ch @ ('\\' | ',' | ';')) => output.push(ch),
            Some(ch) => {
                output.push('\\');
                output.push(ch);
            }
            None => output.push('\\'),
        }
    }
    output
}

/// `offset` excludes colons/semicolons inside a quoted property parameter.
fn offset(line: &str, delimiter: char) -> Option<usize> {
    let mut quoted = false;
    line.char_indices().find_map(|(i, ch)| {
        if ch == '"' {
            quoted = !quoted;
        }
        (!quoted && ch == delimiter).then_some(i)
    })
}

fn timezone_id(zone: &str) -> Option<Tz> {
    let iana = match zone {
        "Eastern Standard Time" => "America/New_York",
        "Central Standard Time" => "America/Chicago",
        "Mountain Standard Time" => "America/Denver",
        "Pacific Standard Time" => "America/Los_Angeles",
        "GMT Standard Time" => "Europe/London",
        "W. Europe Standard Time" => "Europe/Berlin",
        "Central European Standard Time" => "Europe/Warsaw",
        _ => zone,
    };
    iana.parse().ok()
}

fn ical_datetime(
    value: &str,
    parameters: &str,
    default_zone: &str,
    aliases: &BTreeMap<String, Tz>,
) -> io::Result<(DateTime<Utc>, String, bool, Option<NaiveDateTime>)> {
    let mut tzid = None;
    let mut date = value.len() == 8;
    let mut parameters = parameters;
    while !parameters.is_empty() {
        let at = offset(parameters, ';').unwrap_or(parameters.len());
        let part = &parameters[..at];
        parameters = parameters.get(at + 1..).unwrap_or_default();
        if let Some((key, val)) = part.split_once('=') {
            let val = val.trim_matches('"');
            if key.eq_ignore_ascii_case("TZID") {
                tzid = Some(val);
            }
            if key.eq_ignore_ascii_case("VALUE") {
                date = val.eq_ignore_ascii_case("DATE");
            }
        }
    }
    let malformed = || invalid("invalid calendar date or timezone");
    if date {
        let naive = NaiveDate::parse_from_str(value, "%Y%m%d").map_err(|_| malformed())?.and_hms_opt(0, 0, 0).ok_or_else(malformed)?;
        return Ok((naive.and_utc(), "UTC".into(), true, None));
    }
    let mut zone = tzid.unwrap_or(default_zone);
    let local = if let Some(value) = value.strip_suffix('Z') {
        zone = "UTC";
        tzid = None;
        value
    } else {
        value
    };
    let naive = NaiveDateTime::parse_from_str(local, "%Y%m%dT%H%M%S").map_err(|_| malformed())?;
    let timezone = timezone_id(zone).or_else(|| aliases.get(zone).copied()).unwrap_or_else(|| {
        tracing::warn!("unrecognized calendar TZID; using the event timezone or UTC");
        timezone_id(default_zone).unwrap_or(chrono_tz::UTC)
    });
    let time = resolve_local_datetime(naive, timezone).ok_or_else(malformed)?;
    Ok((time, timezone.name().into(), false, tzid.map(|_| naive)))
}

fn resolve_local_datetime(naive: NaiveDateTime, timezone: Tz) -> Option<DateTime<Utc>> {
    timezone.from_local_datetime(&naive).earliest().map(|time| time.to_utc()).or_else(|| {
        // Explicit wall times in a forward gap use the old offset (RFC 5545 §3.3.5).
        let (_, before) = GapInfo::new(&naive, &timezone)?.begin?;
        naive.checked_sub_offset(before.fix()).map(|utc| utc.and_utc())
    })
}

#[derive(Clone, Copy, Default)]
struct IcalDuration {
    days: u64,
    time_secs: i64,
}

impl IcalDuration {
    fn add_to(self, start: DateTime<Utc>, local: Option<NaiveDateTime>, zone: Tz) -> Option<DateTime<Utc>> {
        // RFC 5545 §3.3.6: nominal days/weeks advance wall-clock calendar dates in the event's
        // local timezone across DST transitions; hour/minute/second units add exact elapsed time.
        if self.days > 0
            && zone != chrono_tz::UTC
            && let Some(local) = local
        {
            let target_local = local.checked_add_days(Days::new(self.days))?;
            let day_end = resolve_local_datetime(target_local, zone)?;
            return day_end.checked_add_signed(Duration::try_seconds(self.time_secs)?);
        }
        let total_secs = i64::try_from(self.days).ok()?.checked_mul(86400)?.checked_add(self.time_secs)?;
        start.checked_add_signed(Duration::try_seconds(total_secs)?)
    }
}

fn ical_duration(value: &str) -> io::Result<IcalDuration> {
    let fail = || invalid("invalid calendar duration");
    let value = value.strip_prefix('+').unwrap_or(value).strip_prefix('P').ok_or_else(fail)?;
    let mut time = false;
    let mut number = String::new();
    let mut days = 0u64;
    let mut time_secs = 0i64;
    let mut last = i64::MAX;
    for ch in value.chars() {
        if ch.is_ascii_digit() {
            number.push(ch);
            continue;
        }
        if ch == 'T' && !time && number.is_empty() {
            time = true;
            continue;
        }
        let unit = match (time, ch) {
            (false, 'W') if days == 0 && time_secs == 0 => 604800,
            (false, 'D') if last != 604800 => 86400,
            (true, 'H') if last != 604800 => 3600,
            (true, 'M') => 60,
            (true, 'S') => 1,
            _ => return Err(fail()),
        };
        if unit >= last {
            return Err(fail());
        }
        last = unit;
        match ch {
            'W' => {
                let n: u64 = number.parse().map_err(|_| fail())?;
                days = n.checked_mul(7).and_then(|d| d.checked_add(days)).ok_or_else(fail)?;
            }
            'D' => {
                let n: u64 = number.parse().map_err(|_| fail())?;
                days = n.checked_add(days).ok_or_else(fail)?;
            }
            _ => {
                time_secs =
                    number.parse::<i64>().ok().and_then(|n| n.checked_mul(unit)).and_then(|n| n.checked_add(time_secs)).ok_or_else(fail)?;
            }
        }
        number.clear();
    }
    if !number.is_empty() || last == i64::MAX || value.ends_with('T') {
        return Err(fail());
    }
    // Validate total elapsed seconds still fit in chrono::Duration.
    let total_secs = i64::try_from(days).ok().and_then(|d| d.checked_mul(86400)).and_then(|s| s.checked_add(time_secs)).ok_or_else(fail)?;
    Duration::try_seconds(total_secs).ok_or_else(fail)?;
    Ok(IcalDuration { days, time_secs })
}

fn occurrence_key(value: &str, parameters: &str, timezone: &str, aliases: &BTreeMap<String, Tz>) -> io::Result<String> {
    let (time, _, all_day, _) = ical_datetime(value, parameters, timezone, aliases)?;
    Ok(if all_day { time.date_naive().to_string() } else { time.to_rfc3339() })
}

fn recurrence_dates<'a>(
    fields: impl Iterator<Item = (&'a str, &'a str)>,
    timezone: &str,
    aliases: &BTreeMap<String, Tz>,
    allow_periods: bool,
) -> io::Result<Vec<String>> {
    let mut dates = Vec::new();
    for (parameters, values) in fields {
        for value in values.split(',') {
            if dates.len() == 5000 {
                return Err(invalid("calendar event exceeds recurrence date limit"));
            }
            if let Some((start, end)) = value.split_once('/').filter(|_| allow_periods) {
                let fail = || invalid("invalid calendar recurrence period");
                let (start, zone, all_day, start_local) = ical_datetime(start, parameters, timezone, aliases)?;
                let end = if end.starts_with(['P', '+']) {
                    let tz = timezone_id(&zone).unwrap_or(chrono_tz::UTC);
                    ical_duration(end)?.add_to(start, start_local, tz).ok_or_else(fail)?
                } else {
                    ical_datetime(end, parameters, &zone, aliases)?.0
                };
                if all_day || end <= start {
                    return Err(fail());
                }
                dates.push(format!("{}/{}", start.to_rfc3339(), end.to_rfc3339()));
            } else {
                dates.push(occurrence_key(value, parameters, timezone, aliases)?);
            }
        }
    }
    Ok(dates)
}

fn event(properties: &[(String, String, String)], aliases: &BTreeMap<String, Tz>) -> io::Result<CalendarEventIn> {
    let field = |key: &str| properties.iter().find(|(name, _, _)| name == key).map(|(_, par, val)| (par.as_str(), val.as_str()));
    let value = |key| field(key).map(|(_, v)| v).unwrap_or_default();
    let uid = value("UID").to_owned();
    if uid.is_empty() {
        return Err(invalid("calendar event has no UID"));
    }
    let status = field("STATUS").map_or_else(|| "confirmed".into(), |(_, s)| s.to_ascii_lowercase());
    let original = field("RECURRENCE-ID");
    let (start_params, start_value) = field("DTSTART")
        .or_else(|| if status == "cancelled" { original } else { None })
        .ok_or_else(|| invalid("calendar event has no DTSTART"))?;
    let (starts_at, timezone, all_day, dtstart_local) = ical_datetime(start_value, start_params, "UTC", aliases)?;
    let ends_at = if let Some((par, val)) = field("DTEND") {
        ical_datetime(val, par, &timezone, aliases)?.0
    } else {
        let duration = field("DURATION")
            .map(|(_, value)| ical_duration(value))
            .transpose()?
            .unwrap_or(IcalDuration { days: u64::from(all_day), time_secs: 0 });
        let tz = timezone_id(&timezone).unwrap_or(chrono_tz::UTC);
        duration.add_to(starts_at, dtstart_local, tz).ok_or_else(|| invalid("calendar end date out of range"))?
    };
    let dates = |key| {
        recurrence_dates(
            properties.iter().filter(|(name, _, _)| name == key).map(|(_, par, val)| (par.as_str(), val.as_str())),
            &timezone,
            aliases,
            key == "RDATE",
        )
    };
    let organizer = value("ORGANIZER");
    Ok(CalendarEventIn {
        uid,
        recurrence_id: original.map(|(par, val)| occurrence_key(val, par, &timezone, aliases)).transpose()?.unwrap_or_default(),
        title: text(value("SUMMARY")),
        description: text(value("DESCRIPTION")),
        location: text(value("LOCATION")),
        organizer: organizer.strip_prefix("mailto:").unwrap_or(organizer).into(),
        attendees: properties
            .iter()
            .filter(|(name, _, _)| name == "ATTENDEE")
            .map(|(_, _, value)| value.strip_prefix("mailto:").unwrap_or(value).into())
            .collect(),
        starts_at,
        ends_at,
        exdates: dates("EXDATE")?,
        rdates: dates("RDATE")?,
        dtstart_tz: (!all_day).then(|| timezone.clone()),
        dtstart_local,
        timezone,
        all_day,
        status,
        rrule: field("RRULE").map(|(_, s)| s.into()),
        etag: None,
    })
}

pub fn parse_ics(input: &str) -> io::Result<Vec<CalendarEventIn>> {
    if input.len() > MAX_BYTES {
        return Err(invalid("calendar snapshot exceeds size limit"));
    }
    let mut lines = input.trim_start_matches('\u{feff}').lines().peekable();
    let mut stack = Vec::new();
    let mut properties = Vec::new();
    let mut events = Vec::new();
    let mut aliases = BTreeMap::new();
    let (mut tzid, mut location) = (None, None);
    let mut complete = false;
    while let Some(line) = lines.next() {
        if line.starts_with([' ', '\t']) {
            return Err(invalid("unexpected calendar continuation"));
        }
        let mut line = Cow::Borrowed(line);
        while let Some(continuation) = lines.peek().and_then(|l| l.strip_prefix([' ', '\t'])) {
            line.to_mut().push_str(continuation);
            lines.next();
        }
        if line.is_empty() {
            continue;
        }
        let at = offset(&line, ':').ok_or_else(|| invalid("invalid calendar property"))?;
        let (key, value) = (&line[..at], &line[at + 1..]);
        let (key, params) = key.split_once(';').unwrap_or((key, ""));
        let key = key.to_ascii_uppercase();
        match key.as_str() {
            "BEGIN" => {
                let component = value.to_ascii_uppercase();
                if stack.is_empty() && component != "VCALENDAR" {
                    return Err(invalid("expected VCALENDAR wrapper"));
                }
                if stack.len() >= 32 {
                    return Err(invalid("calendar component nesting limit exceeded"));
                }
                stack.push(component);
            }
            "END" => {
                let component =
                    stack.pop().filter(|c| c.eq_ignore_ascii_case(value)).ok_or_else(|| invalid("unbalanced calendar component"))?;
                if component == "VEVENT" && stack.as_slice() == ["VCALENDAR"] {
                    if events.len() == MAX_EVENTS {
                        return Err(invalid("calendar snapshot exceeds event limit"));
                    }
                    events.push(std::mem::take(&mut properties));
                }
                if component == "VTIMEZONE" && stack.as_slice() == ["VCALENDAR"] {
                    let (id, zone) = (tzid.take(), location.take());
                    if let (Some(id), Some(zone)) = (id, zone) {
                        aliases.insert(id, zone);
                    }
                }
                if stack.is_empty() {
                    complete = true;
                }
            }
            _ if stack.as_slice() == ["VCALENDAR", "VEVENT"] => properties.push((key, params.into(), value.into())),
            "TZID" if stack.as_slice() == ["VCALENDAR", "VTIMEZONE"] => tzid = Some(value.to_owned()),
            "X-LIC-LOCATION" if stack.as_slice() == ["VCALENDAR", "VTIMEZONE"] => location = timezone_id(value.trim()),
            _ if stack.is_empty() => return Err(invalid("calendar property outside VCALENDAR")),
            _ => {}
        }
    }
    if !complete || !stack.is_empty() {
        return Err(invalid("incomplete calendar snapshot"));
    }
    events.into_iter().map(|properties| event(&properties, &aliases)).collect()
}

pub enum Snapshot {
    Unchanged,
    Complete { events: Vec<CalendarEventIn>, etag: Option<String> },
}

pub enum Auth<'a> {
    Basic(&'a str, &'a str),
    Bearer(&'a str),
}

async fn send(request: RequestBuilder) -> io::Result<Response> {
    // reqwest errors can include the resolved URL; never propagate them.
    request.send().await.map_err(|_| invalid("calendar request failed"))
}

async fn response_text(mut response: Response, max_bytes: usize) -> io::Result<String> {
    if !response.status().is_success() {
        return Err(invalid("calendar source returned a non-success status"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| invalid("calendar response was interrupted"))? {
        if chunk.len() > max_bytes - body.len() {
            return Err(invalid("calendar response exceeds size limit"));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| invalid("calendar response is not UTF-8"))
}

pub async fn fetch_ics_source(client: &Client, url: &str, auth: Option<Auth<'_>>, etag: Option<&str>) -> io::Result<Snapshot> {
    let url = Url::parse(url).map_err(|_| invalid("invalid calendar source URL"))?;
    let (body, etag) = match url.scheme() {
        "file" => {
            let path = url.to_file_path().map_err(|_| invalid("invalid calendar file URL"))?;
            let mut text = String::new();
            tokio::fs::File::open(path)
                .await
                .map_err(|_| invalid("calendar file unavailable"))?
                .take((MAX_BYTES + 1) as u64)
                .read_to_string(&mut text)
                .await
                .map_err(|_| invalid("calendar file unreadable"))?;
            (text, None)
        }
        "http" | "https" => {
            let mut request = client.get(url);
            request = match auth {
                Some(Auth::Basic(user, pass)) => request.basic_auth(user, Some(pass)),
                Some(Auth::Bearer(token)) => request.bearer_auth(token),
                None => request,
            };
            if let Some(etag) = etag {
                request = request.header(reqwest::header::IF_NONE_MATCH, etag);
            }
            let response = send(request).await?;
            if response.status() == StatusCode::NOT_MODIFIED {
                if etag.is_none() {
                    return Err(invalid("unexpected calendar not-modified response"));
                }
                return Ok(Snapshot::Unchanged);
            }
            if response.status() != StatusCode::OK {
                return Err(invalid("calendar source did not return a complete snapshot"));
            }
            let etag = response.headers().get(reqwest::header::ETAG).and_then(|v| v.to_str().ok()).map(str::to_owned);
            (response_text(response, MAX_BYTES).await?, etag)
        }
        _ => return Err(invalid("unsupported calendar source scheme")),
    };
    Ok(Snapshot::Complete { events: parse_ics(&body)?, etag })
}

pub async fn fetch_caldav_source(client: &Client, url: &str, username: &str, password: &str) -> io::Result<Snapshot> {
    const REPORT: &str = r#"<c:calendar-query xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav"><d:prop><d:getetag/><c:calendar-data/></d:prop><c:filter><c:comp-filter name="VCALENDAR"><c:comp-filter name="VEVENT"/></c:comp-filter></c:filter></c:calendar-query>"#;
    let response = send(
        client
            .request(reqwest::Method::from_bytes(b"REPORT").expect("valid method"), url)
            .basic_auth(username, Some(password))
            .header("Depth", "1")
            .header(reqwest::header::CONTENT_TYPE, "application/xml")
            .body(REPORT),
    )
    .await?;
    if response.status() != StatusCode::MULTI_STATUS {
        return Err(invalid("CalDAV REPORT did not return multistatus"));
    }
    let body = response_text(response, MAX_BYTES).await?;
    let options = roxmltree::ParsingOptions { nodes_limit: 250_000, ..Default::default() };
    let document = roxmltree::Document::parse_with_options(&body, options).map_err(|_| invalid("invalid CalDAV XML"))?;
    let root = document.root_element();
    if !root.has_tag_name(("DAV:", "multistatus")) {
        return Err(invalid("missing CalDAV multistatus"));
    }
    let mut events = Vec::new();
    for item in root.children().filter(|n| n.has_tag_name(("DAV:", "response"))) {
        let mut found = false;
        for propstat in item.children().filter(|n| n.has_tag_name(("DAV:", "propstat"))) {
            let status = propstat.children().find(|n| n.has_tag_name(("DAV:", "status"))).and_then(|n| n.text());
            if status.and_then(|s| s.split_ascii_whitespace().nth(1)) != Some("200") {
                continue;
            }
            let data =
                propstat.descendants().find(|n| n.has_tag_name(("urn:ietf:params:xml:ns:caldav", "calendar-data"))).and_then(|n| n.text());
            if let Some(data) = data {
                found = true;
                let etag = propstat.descendants().find(|n| n.has_tag_name(("DAV:", "getetag"))).and_then(|n| n.text());
                for mut event in parse_ics(data)? {
                    if events.len() == MAX_EVENTS {
                        return Err(invalid("calendar snapshot exceeds event limit"));
                    }
                    event.etag = etag.map(str::to_owned);
                    events.push(event);
                }
            }
        }
        if !found {
            return Err(invalid("incomplete CalDAV response"));
        }
    }
    Ok(Snapshot::Complete { events, etag: None })
}

#[derive(Deserialize)]
struct ServiceAccount {
    client_email: String,
    private_key: String,
}

fn google_assertion(credentials: &str) -> io::Result<String> {
    let fail = || invalid("invalid Google service account credentials");
    let account: ServiceAccount = serde_json::from_str(credentials).map_err(|_| fail())?;
    let pem = account.private_key.lines().filter(|line| !line.starts_with("-----")).collect::<String>();
    let der = STANDARD.decode(pem).map_err(|_| fail())?;
    let key = RsaKeyPair::from_pkcs8(&der).map_err(|_| fail())?;
    let now = Utc::now().timestamp();
    let claims = json!({
        "iss": account.client_email, "scope": "https://www.googleapis.com/auth/calendar.readonly",
        "aud": "https://oauth2.googleapis.com/token", "iat": now, "exp": now + 3600
    });
    let signing_input =
        format!("{}.{}", URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#), URL_SAFE_NO_PAD.encode(claims.to_string()));
    let mut signature = vec![0; key.public().modulus_len()];
    key.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), signing_input.as_bytes(), &mut signature).map_err(|_| fail())?;
    Ok(format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

fn google_date(value: &Value) -> io::Result<(DateTime<Utc>, bool)> {
    if let Some(time) = value["dateTime"].as_str() {
        return DateTime::parse_from_rfc3339(time)
            .map(|date| (date.with_timezone(&Utc), false))
            .map_err(|_| invalid("invalid Google event time"));
    }
    let day = value["date"].as_str().ok_or_else(|| invalid("missing Google event date"))?;
    let date = NaiveDate::parse_from_str(day, "%Y-%m-%d").map_err(|_| invalid("invalid Google event date"))?;
    Ok((date.and_hms_opt(0, 0, 0).expect("valid midnight").and_utc(), true))
}

#[derive(Default)]
struct GoogleSnapshot {
    events: Vec<CalendarEventIn>,
    masters: BTreeMap<String, usize>,
    overrides: Vec<(usize, String)>,
}

impl GoogleSnapshot {
    fn add_page(&mut self, data: &Value) -> io::Result<()> {
        for item in data["items"].as_array().ok_or_else(|| invalid("incomplete Google calendar response"))? {
            let field = |key: &str| item[key].as_str().unwrap_or_default();
            let cancelled = field("status") == "cancelled";
            let series = item["recurringEventId"].as_str().filter(|id| !id.is_empty());
            let original = &item["originalStartTime"];
            let recurrence_id = original["dateTime"].as_str().or_else(|| original["date"].as_str());
            if cancelled && item["start"].is_null() && series.is_none() {
                // Standalone deletion tombstone, not an exception to a recurring series.
                continue;
            }
            if self.events.len() == MAX_EVENTS {
                return Err(invalid("calendar snapshot exceeds event limit"));
            }
            if series.is_some() && recurrence_id.is_none() {
                return Err(invalid("Google recurring instance has no original start"));
            }
            let start = if cancelled && item["start"].is_null() { original } else { &item["start"] };
            let (starts_at, all_day) = google_date(start)?;
            let ends_at = if cancelled && item["end"].is_null() { starts_at } else { google_date(&item["end"])?.0 };
            let uid =
                item["iCalUID"].as_str().filter(|v| !v.is_empty()).or(series).ok_or_else(|| invalid("Google event has no iCalUID"))?;
            let timezone = start["timeZone"].as_str().or_else(|| data["timeZone"].as_str()).unwrap_or("UTC");
            let recurrence = || item["recurrence"].as_array().into_iter().flatten().filter_map(Value::as_str);
            let dates = |name| {
                recurrence_dates(
                    recurrence().filter_map(|line| {
                        let (property, value) = line.split_once(':')?;
                        let (key, params) = property.split_once(';').unwrap_or((property, ""));
                        (key == name).then_some((params, value))
                    }),
                    timezone,
                    &BTreeMap::new(),
                    name == "RDATE",
                )
            };
            let index = self.events.len();
            if let Some(series) = series {
                self.overrides.push((index, series.into()));
            } else if let Some(id) = item["id"].as_str() {
                self.masters.insert(id.into(), index);
            }
            self.events.push(CalendarEventIn {
                uid: uid.into(),
                recurrence_id: recurrence_id.unwrap_or_default().into(),
                title: field("summary").into(),
                description: field("description").into(),
                location: field("location").into(),
                organizer: item["organizer"]["email"].as_str().unwrap_or_default().into(),
                attendees: item["attendees"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|a| a["email"].as_str().map(str::to_owned))
                    .collect(),
                starts_at,
                ends_at,
                timezone: timezone.into(),
                dtstart_tz: (!all_day).then(|| timezone.into()),
                dtstart_local: None,
                all_day,
                status: item["status"].as_str().unwrap_or("confirmed").into(),
                rrule: recurrence().find_map(|s| s.strip_prefix("RRULE:")).map(str::to_owned),
                exdates: dates("EXDATE")?,
                rdates: dates("RDATE")?,
                etag: item["etag"].as_str().map(str::to_owned),
            });
        }
        Ok(())
    }

    fn complete(mut self) -> Snapshot {
        // Tombstones may only carry the Google event ID, and the master can be on a later page.
        for (index, series) in self.overrides {
            if let Some(&master) = self.masters.get(&series) {
                self.events[index].uid = self.events[master].uid.clone();
            }
        }
        Snapshot::Complete { events: self.events, etag: None }
    }
}

pub async fn fetch_google_calendar_api(client: &Client, credentials: &str, calendar_id: &str) -> io::Result<Snapshot> {
    let assertion = google_assertion(credentials)?;
    let response = send(
        client
            .post("https://oauth2.googleapis.com/token")
            .form(&[("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"), ("assertion", assertion.as_str())]),
    )
    .await?;
    if response.status() != StatusCode::OK {
        return Err(invalid("Google OAuth request failed"));
    }
    let auth: Value =
        serde_json::from_str(&response_text(response, MAX_BYTES).await?).map_err(|_| invalid("invalid Google OAuth response"))?;
    let token = auth["access_token"].as_str().ok_or_else(|| invalid("missing Google access token"))?;
    let mut url = Url::parse("https://www.googleapis.com/calendar/v3/calendars/").expect("valid Google URL");
    url.path_segments_mut().expect("hierarchical URL").pop_if_empty().push(calendar_id).push("events");
    google_calendar_pages(client, url, token, MAX_BYTES).await
}

async fn google_calendar_pages(client: &Client, url: Url, token: &str, mut remaining: usize) -> io::Result<Snapshot> {
    let mut page = None;
    let mut snapshot = GoogleSnapshot::default();
    for _ in 0..100 {
        let mut request = client.get(url.clone()).bearer_auth(token).query(&[("maxResults", "250"), ("showDeleted", "true")]);
        if let Some(value) = page.as_deref() {
            request = request.query(&[("pageToken", value)]);
        }
        let response = send(request).await?;
        if response.status() != StatusCode::OK {
            return Err(invalid("Google calendar did not return a complete page"));
        }
        let body = response_text(response, remaining).await?;
        remaining -= body.len();
        let data: Value = serde_json::from_str(&body).map_err(|_| invalid("invalid Google calendar response"))?;
        snapshot.add_page(&data)?;
        page = data["nextPageToken"].as_str().map(str::to_owned);
        if page.is_none() {
            return Ok(snapshot.complete());
        }
    }
    Err(invalid("Google calendar snapshot exceeds page limit"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_gap_windows_aliases_and_unknown_tzids() {
        let input = "BEGIN:VCALENDAR\n\
            BEGIN:VEVENT\nUID:gap\nDTSTART;TZID=Eastern Standard Time:20260308T023000\nEND:VEVENT\n\
            BEGIN:VEVENT\nUID:alias\nDTSTART;TZID=Custom:20260308T090000\nEND:VEVENT\n\
            BEGIN:VEVENT\nUID:unknown\nDTSTART;TZID=Unknown:20260308T090000\nEND:VEVENT\n\
            BEGIN:VTIMEZONE\nTZID:Custom\nX-LIC-LOCATION:Europe/Berlin\nEND:VTIMEZONE\n\
            END:VCALENDAR";
        let events = parse_ics(input).unwrap();
        assert_eq!(
            events.iter().map(|event| (event.timezone.as_str(), event.starts_at.to_rfc3339())).collect::<Vec<_>>(),
            [
                ("America/New_York", "2026-03-08T07:30:00+00:00".into()),
                ("Europe/Berlin", "2026-03-08T08:00:00+00:00".into()),
                ("UTC", "2026-03-08T09:00:00+00:00".into()),
            ]
        );
        assert_eq!(events[0].dtstart_local, Some("2026-03-08T02:30:00".parse().unwrap()));
    }

    #[test]
    fn rdate_periods_normalize_explicit_ends_and_durations() {
        let input = "BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:period\nDTSTART:20260101T090000Z\n\
            RDATE;VALUE=PERIOD:20260102T090000Z/20260102T113000Z,20260103T090000Z/PT3H\n\
            END:VEVENT\nEND:VCALENDAR";
        assert_eq!(
            parse_ics(input).unwrap()[0].rdates,
            ["2026-01-02T09:00:00+00:00/2026-01-02T11:30:00+00:00", "2026-01-03T09:00:00+00:00/2026-01-03T12:00:00+00:00"]
        );
    }

    #[tokio::test]
    async fn google_snapshot_budget_applies_across_pages() {
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/events", listener.local_addr().unwrap())).unwrap();
        let pages = [r#"{"items":[],"nextPageToken":"continue"}"#, r#"{"items":[]}"#];
        let server = tokio::spawn(async move {
            for body in pages {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                while stream.read_line(&mut line).await.unwrap() != 0 && line != "\r\n" {
                    line.clear();
                }
                stream
                    .write_all(format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes())
                    .await
                    .unwrap();
            }
        });
        let client = Client::builder().no_proxy().timeout(std::time::Duration::from_secs(2)).build().unwrap();
        let result = google_calendar_pages(&client, url, "fixture", pages.iter().map(|page| page.len()).sum::<usize>() - 1).await;
        assert_eq!(result.err().unwrap().to_string(), "calendar response exceeds size limit");
        server.await.unwrap();
    }

    #[test]
    fn google_startless_cancellations_use_the_master_uid_across_pages() {
        let mut snapshot = GoogleSnapshot::default();
        snapshot
            .add_page(&json!({"items":[
                {"id":"deleted-standalone","status":"cancelled"},
                {"id":"deleted-day","status":"cancelled","recurringEventId":"series-day",
                 "originalStartTime":{"date":"2026-04-02"}},
                {"id":"deleted-time","status":"cancelled","recurringEventId":"series-time",
                 "originalStartTime":{"dateTime":"2026-04-02T09:00:00+02:00"}}
            ]}))
            .unwrap();
        snapshot
            .add_page(&json!({"items":[
                {"id":"series-day","iCalUID":"ical-day","start":{"date":"2026-04-01"},"end":{"date":"2026-04-02"},
                 "recurrence":["RRULE:FREQ=DAILY","EXDATE;VALUE=DATE:20260404"]},
                {"id":"series-time","iCalUID":"ical-time","start":{"dateTime":"2026-04-01T09:00:00+02:00"},
                 "end":{"dateTime":"2026-04-01T10:00:00+02:00"},"recurrence":["RRULE:FREQ=DAILY"]}
            ]}))
            .unwrap();
        let Snapshot::Complete { events, .. } = snapshot.complete() else { unreachable!() };
        assert_eq!(events.len(), 4);
        assert_eq!(
            (events[0].uid.as_str(), events[0].recurrence_id.as_str(), events[0].status.as_str()),
            ("ical-day", "2026-04-02", "cancelled")
        );
        assert_eq!(events[0].starts_at.to_rfc3339(), "2026-04-02T00:00:00+00:00");
        assert!(events[0].all_day);
        assert_eq!((events[1].uid.as_str(), events[1].recurrence_id.as_str()), ("ical-time", "2026-04-02T09:00:00+02:00"));
        assert_eq!(events[1].starts_at.to_rfc3339(), "2026-04-02T07:00:00+00:00");
        assert_eq!(events[2].exdates, ["2026-04-04"]);
    }

    #[test]
    fn timed_nominal_day_durations_preserve_wall_clock_across_dst_while_hours_stay_exact() {
        let ics = "\
BEGIN:VCALENDAR\r\n\
VERSION:2.0\r\n\
BEGIN:VEVENT\r\n\
UID:spring-day\r\n\
SUMMARY:Spring P1D\r\n\
DTSTART;TZID=Europe/Berlin:20260328T100000\r\n\
DURATION:P1D\r\n\
RDATE;VALUE=PERIOD;TZID=Europe/Berlin:20260328T100000/P1DT2H\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:spring-hours\r\n\
SUMMARY:Spring PT24H\r\n\
DTSTART;TZID=Europe/Berlin:20260328T100000\r\n\
DURATION:PT24H\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:fall-day\r\n\
SUMMARY:Fall P1D\r\n\
DTSTART;TZID=Europe/Berlin:20261024T100000\r\n\
DURATION:P1D\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:fall-hours\r\n\
SUMMARY:Fall PT24H\r\n\
DTSTART;TZID=Europe/Berlin:20261024T100000\r\n\
DURATION:PT24H\r\n\
END:VEVENT\r\n\
END:VCALENDAR\r\n";
        let events = parse_ics(ics).unwrap();
        assert_eq!(events.len(), 4);
        // Spring forward (2026-03-29): 10:00 CET (+01) -> 10:00 CEST (+02) = 08:00Z (23h elapsed).
        assert_eq!(events[0].starts_at.to_rfc3339(), "2026-03-28T09:00:00+00:00");
        assert_eq!(events[0].ends_at.to_rfc3339(), "2026-03-29T08:00:00+00:00");
        assert_eq!(events[0].rdates, ["2026-03-28T09:00:00+00:00/2026-03-29T10:00:00+00:00"]);
        // Exact 24h across spring forward -> 11:00 CEST = 09:00Z.
        assert_eq!(events[1].ends_at.to_rfc3339(), "2026-03-29T09:00:00+00:00");
        // Fall back (2026-10-25): 10:00 CEST (+02) -> 10:00 CET (+01) = 09:00Z (25h elapsed).
        assert_eq!(events[2].starts_at.to_rfc3339(), "2026-10-24T08:00:00+00:00");
        assert_eq!(events[2].ends_at.to_rfc3339(), "2026-10-25T09:00:00+00:00");
        // Exact 24h across fall back -> 09:00 CET = 08:00Z.
        assert_eq!(events[3].ends_at.to_rfc3339(), "2026-10-25T08:00:00+00:00");
    }
}
