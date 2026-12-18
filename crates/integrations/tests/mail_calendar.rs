use hub_integrations::{calendar_sync, imap_sync, local_llm_bi, mail_parse};
use sha2::{Digest, Sha256};
use std::io::Cursor;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const MESSAGE: &[u8] = b"From: Sender <sender@example.org>\r\nTo: you@example.org\r\nMessage-ID: <child@example.org>\r\nReferences: <root@example.org> <parent@example.org>\r\nSubject: =?UTF-8?B?Q2Fmw6k=?=\r\nX-Spam-Flag: NO\r\nContent-Type: text/html; charset=utf-8\r\n\r\n<p>Hello <b>world</b></p>";

#[test]
fn mime_headers_html_and_original_hash() {
    let msg = mail_parse::parse_eml(MESSAGE, "INBOX").unwrap();
    assert_eq!(msg.subject, "Café");
    assert_eq!(msg.from_name, "Sender");
    assert_eq!(msg.from_domain, "example.org");
    assert_eq!(msg.thread_key, "root@example.org");
    assert_eq!(msg.raw_headers["x-spam-flag"], "NO");
    assert_eq!(msg.body_text.trim(), "Hello world");
    assert_eq!(msg.content_sha256.unwrap(), hex::encode(Sha256::digest(MESSAGE)));
}

#[test]
fn multipart_prefers_plain_text_and_reports_attachment_names() {
    let message = b"Subject: Re: Status\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=mix\r\n\r\n\
--mix\r\nContent-Type: multipart/alternative; boundary=alt\r\n\r\n\
--alt\r\nContent-Type: text/html\r\n\r\n<p>HTML</p>\r\n\
--alt\r\nContent-Type: text/plain\r\n\r\nPreferred plain text\r\n--alt--\r\n\
--mix\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=report.txt\r\n\r\nAttachment\r\n--mix--\r\n";
    let message = mail_parse::parse_eml(message, "INBOX").unwrap();
    assert_eq!(message.body_text.trim(), "Preferred plain text");
    assert_eq!(message.thread_key, "status");
    assert!(message.has_attachments);
    assert_eq!(message.attachment_names, ["report.txt"]);
}

#[test]
fn mbox_splits_takeout_envelopes_and_unquotes_body() {
    let data = b"From sender@example.org Sat Jan  1 00:00:00 2022\nSubject: First\n\n>From body\nFrom not a separator\nFrom sender@example.org Sat Jan  1 00:00:01 2022\nSubject: Second\n\nSecond body\n";
    let messages = mail_parse::iter_mbox_messages(Cursor::new(data), "Archive").collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].subject, "First");
    assert!(messages[0].body_text.contains("From body\nFrom not a separator"));
    assert_eq!(messages[1].folder, "Archive");
}

#[test]
fn ical_unfolds_and_keeps_recurrence_and_timezone() {
    let events = calendar_sync::parse_ics("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:one\r\nSUMMARY:Folded \r\n line\r\nDTSTART;VALUE=DATE:20260701\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:two\r\nDTSTART;TZID=Europe/Berlin:20260701T120000\r\nDURATION:PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n").unwrap();
    assert_eq!(events[0].title, "Folded line");
    assert!(events[0].all_day);
    assert_eq!(events[0].rrule.as_deref(), Some("FREQ=WEEKLY"));
    assert_eq!(events[1].timezone, "Europe/Berlin");
    assert_eq!(events[1].starts_at.to_rfc3339(), "2026-07-01T10:00:00+00:00");
    assert_eq!((events[1].ends_at - events[1].starts_at).num_hours(), 1);
}

#[test]
fn ical_preserves_multi_line_recurrence_dates_and_normalizes_override_keys() {
    let input = "BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:one\n\
        DTSTART;TZID=Europe/Berlin:20260328T090000\nRRULE:FREQ=DAILY;COUNT=4\n\
        EXDATE;TZID=Europe/Berlin:20260329T090000,20260330T090000\nEXDATE:20260331T070000Z\n\
        RDATE;TZID=Europe/Berlin:20260401T090000,20260402T090000\nRDATE;VALUE=DATE:20260403\n\
        END:VEVENT\nBEGIN:VEVENT\nUID:one\n\
        RECURRENCE-ID;TZID=Europe/Berlin:20260328T090000\nSTATUS:CANCELLED\n\
        END:VEVENT\nEND:VCALENDAR\n";
    let events = calendar_sync::parse_ics(input).unwrap();
    assert_eq!(events[0].dtstart_tz.as_deref(), Some("Europe/Berlin"));
    assert_eq!(events[0].exdates, ["2026-03-29T07:00:00+00:00", "2026-03-30T07:00:00+00:00", "2026-03-31T07:00:00+00:00"]);
    assert_eq!(events[0].rdates, ["2026-04-01T07:00:00+00:00", "2026-04-02T07:00:00+00:00", "2026-04-03"]);
    assert_eq!(events[1].recurrence_id, "2026-03-28T08:00:00+00:00");
    assert_eq!(events[1].status, "cancelled");
}

#[test]
fn plain_imap_is_loopback_only() {
    for host in ["example.org", "127.0.0.2", "localhost.example.org", "0.0.0.0"] {
        assert!(imap_sync::validate_transport(host, imap_sync::TlsMode::Plain).is_err());
    }
    assert!(imap_sync::validate_transport("::1", imap_sync::TlsMode::Plain).is_ok());
    assert!(imap_sync::validate_transport("example.org", imap_sync::TlsMode::Tls).is_ok());
}

#[test]
fn llm_json_is_strict_but_accepts_fences() {
    let result = local_llm_bi::parse_response("```json\n{\"classification\":\"invoice\",\"is_junk\":false,\"priority\":\"high\",\"summary\":\"Bill due\",\"action_items\":[\"Pay bill\"],\"topics\":[],\"vendor\":\"Acme\"}\n```").unwrap();
    assert_eq!(result.vendor.as_deref(), Some("Acme"));
    assert!(local_llm_bi::parse_response("{\"classification\":\"invoice\"}").is_err());
}

#[tokio::test]
async fn local_llm_bi_disables_thinking_in_chat_completions() {
    use axum::{Json, Router, routing::post};
    use serde_json::{Value, json};

    let (sent, mut received) = mpsc::unbounded_channel::<Value>();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new().route(
            "/chat/completions",
            post(move |Json(body): Json<Value>| {
                let sent = sent.clone();
                async move {
                    let is_digest = body["messages"][0]["content"].as_str().unwrap_or("").contains("digest facts");
                    sent.send(body).unwrap();
                    let content = if is_digest {
                        json!({"summary": "All caught up"}).to_string()
                    } else {
                        json!({
                            "classification": "invoice",
                            "is_junk": false,
                            "priority": "normal",
                            "summary": "Monthly bill",
                            "action_items": [],
                            "topics": ["billing"],
                            "vendor": "Acme"
                        })
                        .to_string()
                    };
                    Json(json!({"choices": [{"finish_reason": "stop", "message": {"content": content}}]}))
                }
            }),
        );
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base_url = format!("http://{addr}");
    let analysis = local_llm_bi::analyze(&client, &base_url, "test-model", "{\"subject\":\"Invoice\"}").await.unwrap();
    assert_eq!(analysis.classification, "invoice");
    let req = received.try_recv().unwrap();
    assert_eq!(req["chat_template_kwargs"]["enable_thinking"], json!(false));

    let summary = local_llm_bi::digest(&client, &base_url, "test-model", "2 invoices").await.unwrap();
    assert_eq!(summary, "All caught up");
    let req = received.try_recv().unwrap();
    assert_eq!(req["chat_template_kwargs"]["enable_thinking"], json!(false));

    server.abort();
    let _ = server.await;
}

type ImapFixtureSocket = BufReader<TcpStream>;

async fn expect_imap_command(socket: &mut ImapFixtureSocket, expected: &str) {
    let mut command = String::new();
    socket.read_line(&mut command).await.unwrap();
    assert_eq!(command, expected);
}

async fn imap_exchange(socket: &mut ImapFixtureSocket, expected: &str, response: &str) {
    expect_imap_command(socket, expected).await;
    socket.write_all(response.as_bytes()).await.unwrap();
}

async fn imap_search_fixture<F>(
    start_uid: u32,
    search: impl Into<String>,
    fetch: impl FnOnce(ImapFixtureSocket) -> F + Send + 'static,
) -> (u16, tokio::task::JoinHandle<()>)
where
    F: Future<Output = ()> + Send + 'static,
{
    let search = search.into();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        socket.write_all(b"* OK ready\r\n").await.unwrap();
        imap_exchange(&mut socket, "H1 LOGIN \"user\" \"test\"\r\n", "H1 OK\r\n").await;
        imap_exchange(&mut socket, "H2 SELECT \"INBOX\"\r\n", "* OK [UIDVALIDITY 7] current\r\nH2 OK\r\n").await;
        imap_exchange(&mut socket, &format!("H3 UID SEARCH UID {start_uid}:*\r\n"), &format!("* SEARCH {search}\r\nH3 OK\r\n")).await;
        fetch(socket).await;
    });
    (port, server)
}

async fn imap_fetch_fixture(search: &'static str, fetch: String) -> (u16, tokio::task::JoinHandle<()>) {
    imap_search_fixture(1, search.replace(',', " "), move |mut socket| async move {
        imap_exchange(&mut socket, &format!("H4 UID FETCH {search} (UID FLAGS BODY.PEEK[])\r\n"), &fetch).await;
    })
    .await
}

#[tokio::test]
async fn imap_resets_uidvalidity_and_fetches_dovecot_attribute_order_and_empty_bodies() {
    let (port, server) = imap_fetch_fixture(
        "42,43,44",
        format!(
            "* 1 FETCH (BODY[] {{{}+}}\r\n{} FLAGS (\\Seen) UID 42)\r\n\
             * 2 FETCH (UID 43 BODY[] \"\" FLAGS ())\r\n\
             * 3 FETCH (FLAGS (\\Seen) UID 44 BODY[] {{0}}\r\n)\r\nH4 OK\r\n",
            MESSAGE.len(),
            std::str::from_utf8(MESSAGE).unwrap(),
        ),
    )
    .await;
    let connection = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
    let cursor = serde_json::json!({"INBOX":{"uidvalidity":6,"last_uid":200}});
    let (batch, cursor) = imap_sync::sync_imap(&connection, &["INBOX".into()], &cursor, |message, raw| {
        let uid = message.imap_location.as_ref().unwrap().uid;
        assert_eq!(raw, if uid == 42 { MESSAGE } else { &[] });
        Ok(None)
    })
    .await
    .unwrap();
    server.await.unwrap();
    assert_eq!(batch.iter().map(|message| message.is_read).collect::<Vec<_>>(), [true, false, true]);
    let locations = batch.iter().map(|message| message.imap_location.as_ref().unwrap()).collect::<Vec<_>>();
    assert_eq!(locations.iter().map(|location| location.uid).collect::<Vec<_>>(), [42, 43, 44]);
    assert!(locations.iter().all(|location| location.uidvalidity == 7));
    assert_eq!(cursor, serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":44}}));
}

#[tokio::test]
async fn imap_rejects_nil_missing_duplicate_and_unrequested_fetch_uids() {
    for response in [
        "* 1 FETCH (UID 42 BODY[] NIL)\r\n* 2 FETCH (UID 43 BODY[] \"\")\r\nH4 OK\r\n",
        "* 1 FETCH (UID 42 BODY[] \"\")\r\n* 2 FETCH (UID 43 FLAGS (\\Seen))\r\nH4 OK\r\n",
        "* 1 FETCH (UID 42 BODY[] \"\")\r\n* 2 FETCH (UID 42 BODY[] \"\")\r\nH4 OK\r\n",
        "* 1 FETCH (UID 42 BODY[] \"\")\r\n* 2 FETCH (UID 44 BODY[] \"\")\r\nH4 OK\r\n",
    ] {
        let (port, server) = imap_fetch_fixture("42,43", response.into()).await;
        let connection =
            imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
        let result = imap_sync::sync_imap(&connection, &["INBOX".into()], &serde_json::Value::Null, |_, _| Ok(None)).await;
        assert_eq!(result.unwrap_err(), imap_sync::ImapSyncError::FetchFailed);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn imap_archives_large_mail_and_continues_to_the_next_uid() {
    const SIZE: usize = 15 * 1024 * 1024 + 1;
    let mut fetch = String::with_capacity(SIZE + 256);
    fetch.push_str(&format!("* 1 FETCH (UID 42 BODY[] {{{SIZE}}}\r\n"));
    let start = fetch.len();
    fetch.push_str("Subject: Large message\r\n\r\n");
    fetch.extend(std::iter::repeat_n('x', start + SIZE - fetch.len()));
    let raw = &fetch.as_bytes()[start..];
    let hash = hex::encode(Sha256::digest(raw));
    assert_eq!(mail_parse::parse_eml(raw, "INBOX").unwrap_err().kind(), std::io::ErrorKind::InvalidData);
    fetch.push_str(")\r\n* 2 FETCH (UID 43 BODY[] \"\")\r\nH4 OK\r\n");
    let (port, server) = imap_fetch_fixture("42,43", fetch).await;
    let connection = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
    let (batch, cursor) = imap_sync::sync_imap(&connection, &["INBOX".into()], &serde_json::Value::Null, |message, raw| {
        let uid = message.imap_location.as_ref().unwrap().uid;
        if uid == 42 {
            assert_eq!(raw.len(), SIZE);
            assert_eq!(hex::encode(Sha256::digest(raw)), hash);
            assert_eq!(message.content_sha256.as_deref(), Some(hash.as_str()));
            assert_eq!(message.size_bytes, SIZE as i64);
            assert_eq!(message.subject, "Large message");
        } else {
            assert!(raw.is_empty());
        }
        Ok(Some(format!("archive/{uid}.eml")))
    })
    .await
    .unwrap();
    server.await.unwrap();
    assert_eq!(
        batch.iter().map(|message| message.raw_path.as_deref()).collect::<Vec<_>>(),
        [Some("archive/42.eml"), Some("archive/43.eml")]
    );
    assert_eq!(cursor, serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":43}}));
}

#[tokio::test]
async fn imap_distinguishes_invalid_oversized_and_truncated_literals() {
    for (literal, expected) in [
        ("{+4}\r\n", "invalid IMAP literal length"),
        ("{67108865}\r\n", "IMAP literal exceeds 64 MiB"),
        ("{4}\r\nabc", "IMAP literal read failed"),
    ] {
        let (port, server) = imap_fetch_fixture("42", format!("* 1 FETCH (UID 42 BODY[] {literal}")).await;
        let connection =
            imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
        let result =
            imap_sync::sync_imap(&connection, &["INBOX".into()], &serde_json::Value::Null, |_, _| panic!("unexpected archive")).await;
        assert_eq!(result.unwrap_err(), imap_sync::ImapSyncError::ProtocolError(expected));
        server.await.unwrap();
    }
}

async fn advance_imap_time(seconds: u64) {
    // Keep auto-advance off while either side waits for real TCP readiness.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

async fn expect_imap_disconnect(socket: &mut ImapFixtureSocket) {
    let mut command = String::new();
    socket.read_line(&mut command).await.unwrap();
    assert!(command.is_empty(), "unexpected IMAP command after the budget: {command:?}");
}

async fn send_imap_body(socket: &mut ImapFixtureSocket, observed: &mut mpsc::UnboundedReceiver<i64>, uid: i64) {
    let response = format!("* {} FETCH (UID {uid} BODY[] \"\")\r\n", uid - 41);
    socket.write_all(response.as_bytes()).await.unwrap();
    assert_eq!(observed.recv().await, Some(uid));
}

#[tokio::test]
async fn imap_finishes_slow_fetch_group_and_resumes_at_first_unfetched_uid() {
    let (archived, mut observed) = mpsc::unbounded_channel();
    let (port, server) = imap_search_fixture(42, "47 43 46 42 45 44", move |mut socket| async move {
        expect_imap_command(&mut socket, "H4 UID FETCH 42,43,44,45,46 (UID FLAGS BODY.PEEK[])\r\n").await;
        for uid in 42..=46 {
            advance_imap_time(25).await;
            send_imap_body(&mut socket, &mut observed, uid).await;
        }
        // The group is still in flight at +125s: all bodies arrived, but no tagged OK yet.
        socket.write_all(b"H4 OK\r\n").await.unwrap();
        expect_imap_disconnect(&mut socket).await;
    })
    .await;

    let connection = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
    let folders = ["INBOX".into(), "[Gmail]/Sent Mail".into()];
    let cursor = serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":41},"[Gmail]/Sent Mail":{"uidvalidity":9,"last_uid":88}});
    let (batch, checkpoint) = imap_sync::sync_imap(&connection, &folders, &cursor, move |message, _| {
        archived.send(message.imap_location.as_ref().unwrap().uid).unwrap();
        Ok(None)
    })
    .await
    .unwrap();
    server.await.unwrap();
    assert_eq!(batch.iter().map(|message| message.imap_location.as_ref().unwrap().uid).collect::<Vec<_>>(), [42, 43, 44, 45, 46]);
    assert_eq!(
        checkpoint,
        serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":46},"[Gmail]/Sent Mail":{"uidvalidity":9,"last_uid":88}})
    );

    let (port, server) = imap_search_fixture(47, "47", |mut socket| async move {
        let response =
            format!("* 6 FETCH (UID 47 BODY[] {{{}}}\r\n{})\r\nH4 OK\r\n", MESSAGE.len(), std::str::from_utf8(MESSAGE).unwrap(),);
        imap_exchange(&mut socket, "H4 UID FETCH 47 (UID FLAGS BODY.PEEK[])\r\n", &response).await;
        imap_exchange(&mut socket, "H5 SELECT \"[Gmail]/Sent Mail\"\r\n", "* OK [UIDVALIDITY 9] current\r\nH5 OK\r\n").await;
        imap_exchange(&mut socket, "H6 UID SEARCH UID 89:*\r\n", "* SEARCH\r\nH6 OK\r\n").await;
    })
    .await;
    let connection = imap_sync::Connection { port, ..connection };
    let (batch, checkpoint) = imap_sync::sync_imap(&connection, &folders, &checkpoint, |_, raw| {
        assert_eq!(raw, MESSAGE);
        Ok(None)
    })
    .await
    .unwrap();
    server.await.unwrap();
    let [message] = batch.as_slice() else { panic!("expected exactly the resumed message") };
    let location = message.imap_location.as_ref().unwrap();
    assert_eq!((location.folder.as_str(), location.uidvalidity, location.uid), ("INBOX", 7, 47));
    assert_eq!(message.subject, "Café");
    assert_eq!(
        checkpoint,
        serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":47},"[Gmail]/Sent Mail":{"uidvalidity":9,"last_uid":88}})
    );
}

#[tokio::test]
async fn imap_hard_timeout_returns_only_acknowledged_groups() {
    for acknowledge_first_group in [false, true] {
        let (archived, mut observed) = mpsc::unbounded_channel();
        let (port, server) = imap_search_fixture(42, "42 43 44 45 46 47 48 49", move |mut socket| async move {
            expect_imap_command(&mut socket, "H4 UID FETCH 42,43,44,45,46 (UID FLAGS BODY.PEEK[])\r\n").await;
            let partial_uids = if acknowledge_first_group {
                for uid in 42..=46 {
                    send_imap_body(&mut socket, &mut observed, uid).await;
                }
                socket.write_all(b"H4 OK\r\n").await.unwrap();
                expect_imap_command(&mut socket, "H5 UID FETCH 47,48,49 (UID FLAGS BODY.PEEK[])\r\n").await;
                [49, 47]
            } else {
                [46, 42]
            };
            for uid in partial_uids {
                send_imap_body(&mut socket, &mut observed, uid).await;
            }
            // These bodies were processed, but this FETCH never receives its tagged OK.
            advance_imap_time(250).await;
            expect_imap_disconnect(&mut socket).await;
        })
        .await;

        let connection =
            imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
        let cursor = serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":41}});
        let result = imap_sync::sync_imap(&connection, &["INBOX".into()], &cursor, move |message, _| {
            archived.send(message.imap_location.as_ref().unwrap().uid).unwrap();
            Ok(None)
        })
        .await;
        server.await.unwrap();
        if acknowledge_first_group {
            let (batch, checkpoint) = result.unwrap();
            assert_eq!(batch.iter().map(|message| message.imap_location.as_ref().unwrap().uid).collect::<Vec<_>>(), [42, 43, 44, 45, 46]);
            assert_eq!(checkpoint, serde_json::json!({"INBOX":{"uidvalidity":7,"last_uid":46}}));
        } else {
            assert_eq!(result.unwrap_err(), imap_sync::ImapSyncError::TimedOut);
        }
    }
}

#[test]
fn gmail_app_password_strips_display_spaces_only() {
    assert_eq!(imap_sync::normalize_gmail_app_password("abcd efgh ijkl mnop"), "abcdefghijklmnop");
    assert_eq!(imap_sync::normalize_gmail_app_password("ABCD 1234 efgh 5678"), "ABCD1234efgh5678");
    assert_eq!(imap_sync::normalize_gmail_app_password("abcdefghijklmnop"), "abcdefghijklmnop");
    assert_eq!(imap_sync::normalize_gmail_app_password("pass with spaces"), "pass with spaces");
    assert_eq!(imap_sync::normalize_gmail_app_password("abcd efgh ijkl mno!"), "abcd efgh ijkl mno!");
}

#[tokio::test]
async fn imap_distinguishes_connection_auth_folder_and_archive_failures() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // 1. Connection refused -> ConnectionFailed
    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = closed_listener.local_addr().unwrap().port();
    drop(closed_listener);
    let conn = imap_sync::Connection {
        host: "127.0.0.1",
        port: closed_port,
        tls: imap_sync::TlsMode::Plain,
        username: "user",
        password: "secret",
    };
    let err = imap_sync::sync_imap(&conn, &["INBOX".into()], &serde_json::Value::Null, |_, _| Ok(None)).await.unwrap_err();
    assert_eq!(err, imap_sync::ImapSyncError::ConnectionFailed);
    assert_eq!(err.message(), "IMAP connection failed");

    // 2. LOGIN rejected -> AuthenticationFailed
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        socket.write_all(b"* OK Gimap ready\r\n").await.unwrap();
        let mut cmd = String::new();
        socket.read_line(&mut cmd).await.unwrap();
        assert_eq!(cmd, "H1 LOGIN \"user\" \"wrong\"\r\n");
        socket.write_all(b"H1 NO [AUTHENTICATIONFAILED] Invalid credentials\r\n").await.unwrap();
    });
    let conn = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "wrong" };
    let err = imap_sync::sync_imap(&conn, &["INBOX".into()], &serde_json::Value::Null, |_, _| Ok(None)).await.unwrap_err();
    server.await.unwrap();
    assert_eq!(err, imap_sync::ImapSyncError::AuthenticationFailed);
    assert_eq!(err.message(), "IMAP authentication failed");

    // 3. SELECT "[Gmail]/Sent Mail" rejected -> FolderSelectionFailed
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        socket.write_all(b"* OK Gimap ready\r\n").await.unwrap();
        let mut cmd = String::new();
        socket.read_line(&mut cmd).await.unwrap();
        assert_eq!(cmd, "H1 LOGIN \"user\" \"test\"\r\n");
        socket.write_all(b"H1 OK authenticated\r\n").await.unwrap();
        cmd.clear();
        socket.read_line(&mut cmd).await.unwrap();
        assert_eq!(cmd, "H2 SELECT \"[Gmail]/Sent Mail\"\r\n");
        socket.write_all(b"H2 NO [NONEXISTENT] Unknown Mailbox\r\n").await.unwrap();
    });
    let conn = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
    let err = imap_sync::sync_imap(&conn, &["[Gmail]/Sent Mail".into()], &serde_json::Value::Null, |_, _| Ok(None)).await.unwrap_err();
    server.await.unwrap();
    assert_eq!(err, imap_sync::ImapSyncError::FolderSelectionFailed);
    assert_eq!(err.message(), "IMAP folder selection failed");

    // 4. Archive callback failure -> ArchiveFailed
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        socket.write_all(b"* OK ready\r\n").await.unwrap();
        for (expected, response) in [
            ("H1 LOGIN \"user\" \"test\"\r\n", "H1 OK\r\n".to_string()),
            ("H2 SELECT \"[Gmail]/Sent Mail\"\r\n", "* OK [UIDVALIDITY 7] current\r\nH2 OK\r\n".into()),
            ("H3 UID SEARCH UID 1:*\r\n", "* SEARCH 12\r\nH3 OK\r\n".into()),
            (
                "H4 UID FETCH 12 (UID FLAGS BODY.PEEK[])\r\n",
                format!(
                    "* 1 FETCH (UID 12 FLAGS (\\Seen) BODY[] {{{}}}\r\n{})\r\nH4 OK\r\n",
                    MESSAGE.len(),
                    std::str::from_utf8(MESSAGE).unwrap()
                ),
            ),
        ] {
            let mut cmd = String::new();
            socket.read_line(&mut cmd).await.unwrap();
            assert_eq!(cmd, expected);
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let conn = imap_sync::Connection { host: "127.0.0.1", port, tls: imap_sync::TlsMode::Plain, username: "user", password: "test" };
    let err = imap_sync::sync_imap(&conn, &["[Gmail]/Sent Mail".into()], &serde_json::Value::Null, |_, _| {
        Err(std::io::Error::other("disk full"))
    })
    .await
    .unwrap_err();
    server.await.unwrap();
    assert_eq!(err, imap_sync::ImapSyncError::ArchiveFailed);
    assert_eq!(err.message(), "IMAP message archive failed");
}

#[tokio::test]
async fn ics_304_is_not_an_empty_snapshot() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/private?token=secret", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            let n = socket.read_line(&mut line).await.unwrap();
            if n == 0 || line == "\r\n" {
                break;
            }
            headers.push_str(&line);
        }
        assert!(headers.to_ascii_lowercase().contains("if-none-match: \"v1\""));
        socket.write_all(b"HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n").await.unwrap();
    });
    let fetched = calendar_sync::fetch_ics_source(&reqwest::Client::new(), &url, None, Some("\"v1\"")).await.unwrap();
    assert!(matches!(fetched, calendar_sync::Snapshot::Unchanged));
    server.await.unwrap();
}
