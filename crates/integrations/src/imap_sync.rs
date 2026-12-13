//! Incremental read-only retrieval of message bodies over IMAP.

use crate::mail_parse::parse_bounded_eml;
use contracts::{MailImapLocationIn, MailMessageIn};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{Instant, timeout},
};
use tokio_rustls::TlsConnector;

// Gmail accepts messages up to 50 MB. Bound one wire message at a time,
// independently of the smaller local export limit.
const MAX_LITERAL_BYTES: usize = 64 * 1024 * 1024;

// Finish the current FETCH before yielding. The hard limit still leaves time
// to persist the page within the API's eight-minute account sync budget.
const FETCH_GROUP: usize = 5;
const PAGE_BUDGET: Duration = Duration::from_secs(90);
const SYNC_TIMEOUT: Duration = Duration::from_secs(240);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImapSyncError {
    InvalidConfig(&'static str),
    ConnectionFailed,
    TlsHandshakeFailed,
    ServerGreetingFailed,
    StarttlsFailed,
    AuthenticationFailed,
    FolderSelectionFailed,
    SearchFailed,
    FetchFailed,
    MessageParseFailed,
    ArchiveFailed,
    ProtocolError(&'static str),
    TimedOut,
}

impl ImapSyncError {
    pub const fn message(self) -> &'static str {
        match self {
            Self::InvalidConfig(message) | Self::ProtocolError(message) => message,
            Self::ConnectionFailed => "IMAP connection failed",
            Self::TlsHandshakeFailed => "IMAP TLS handshake failed",
            Self::ServerGreetingFailed => "IMAP server greeting failed",
            Self::StarttlsFailed => "IMAP STARTTLS failed",
            Self::AuthenticationFailed => "IMAP authentication failed",
            Self::FolderSelectionFailed => "IMAP folder selection failed",
            Self::SearchFailed => "IMAP message search failed",
            Self::FetchFailed => "IMAP message fetch failed",
            Self::MessageParseFailed => "IMAP message parsing failed",
            Self::ArchiveFailed => "IMAP message archive failed",
            Self::TimedOut => "IMAP sync timed out",
        }
    }

    pub const fn category(self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "invalid_config",
            Self::ConnectionFailed => "connection",
            Self::TlsHandshakeFailed => "tls",
            Self::ServerGreetingFailed => "greeting",
            Self::StarttlsFailed => "starttls",
            Self::AuthenticationFailed => "authentication",
            Self::FolderSelectionFailed => "folder_selection",
            Self::SearchFailed => "search",
            Self::FetchFailed => "fetch",
            Self::MessageParseFailed => "parse",
            Self::ArchiveFailed => "archive",
            Self::ProtocolError(_) => "protocol",
            Self::TimedOut => "timeout",
        }
    }
}

impl fmt::Display for ImapSyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for ImapSyncError {}

/// Strip display spaces from a 16-character Google app password (`xxxx xxxx xxxx xxxx`).
pub fn normalize_gmail_app_password(password: &str) -> Cow<'_, str> {
    let bytes = password.as_bytes();
    if bytes.len() == 19
        && bytes[4] == b' '
        && bytes[9] == b' '
        && bytes[14] == b' '
        && bytes.iter().enumerate().all(|(i, b)| matches!(i, 4 | 9 | 14) || b.is_ascii_alphanumeric())
    {
        Cow::Owned(password.replace(' ', ""))
    } else {
        Cow::Borrowed(password)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TlsMode {
    #[default]
    Tls,
    Starttls,
    Plain,
}

impl std::str::FromStr for TlsMode {
    type Err = io::Error;
    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "tls" => Ok(Self::Tls),
            "starttls" => Ok(Self::Starttls),
            "plain" => Ok(Self::Plain),
            _ => Err(invalid("invalid IMAP TLS mode")),
        }
    }
}

pub struct Connection<'a> {
    pub host: &'a str,
    pub port: u16,
    pub tls: TlsMode,
    pub username: &'a str,
    pub password: &'a str,
}

#[derive(Default, Serialize, Deserialize)]
struct FolderCursor {
    uidvalidity: u32,
    last_uid: u32,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub fn validate_transport(host: &str, tls: TlsMode) -> io::Result<()> {
    if tls == TlsMode::Plain && !matches!(host, "127.0.0.1" | "::1" | "localhost") {
        return Err(invalid("plain IMAP requires an explicit loopback host"));
    }
    Ok(())
}

fn quote(value: &str) -> Result<String, ImapSyncError> {
    if value.chars().any(char::is_control) {
        return Err(ImapSyncError::InvalidConfig("IMAP argument contains control characters"));
    }
    Ok(format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\"")))
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type Imap = BufReader<Box<dyn Stream>>;

async fn tls(socket: Box<dyn Stream>, host: &str) -> Result<Box<dyn Stream>, ImapSyncError> {
    let name = ServerName::try_from(host.to_owned()).map_err(|_| ImapSyncError::InvalidConfig("invalid IMAP TLS server name"))?;
    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|_| ImapSyncError::InvalidConfig("invalid IMAP TLS configuration"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Box::new(TlsConnector::from(Arc::new(config)).connect(name, socket).await.map_err(|_| ImapSyncError::TlsHandshakeFailed)?))
}

async fn line(socket: &mut Imap) -> Result<String, ImapSyncError> {
    const MAX_LINE: usize = 4 * 1024 * 1024;
    let mut bytes = Vec::new();
    socket
        .take(MAX_LINE as u64)
        .read_until(b'\n', &mut bytes)
        .await
        .map_err(|_| ImapSyncError::ProtocolError("IMAP connection read failed"))?;
    if !bytes.ends_with(b"\r\n") {
        return Err(ImapSyncError::ProtocolError("incomplete or oversized IMAP response line"));
    }
    bytes.truncate(bytes.len() - 2);
    String::from_utf8(bytes).map_err(|_| ImapSyncError::ProtocolError("invalid IMAP response line"))
}

async fn command(
    socket: &mut Imap,
    sequence: &mut u64,
    cmd: &str,
    on_reject: ImapSyncError,
    mut response: impl FnMut(&str, Option<&[u8]>) -> Result<(), ImapSyncError>,
) -> Result<(), ImapSyncError> {
    // Only one command is outstanding at a time.
    *sequence += 1;
    let tag = format!("H{sequence} ");
    socket
        .write_all(format!("{tag}{cmd}\r\n").as_bytes())
        .await
        .map_err(|_| ImapSyncError::ProtocolError("IMAP connection write failed"))?;
    socket.flush().await.map_err(|_| ImapSyncError::ProtocolError("IMAP connection write failed"))?;
    loop {
        let mut text = line(socket).await?;
        if let Some(status) = text.strip_prefix(tag.as_str()) {
            return if status.split_ascii_whitespace().next().is_some_and(|s| s.eq_ignore_ascii_case("OK")) {
                Ok(())
            } else {
                Err(on_reject)
            };
        }
        if text.to_ascii_uppercase().starts_with("* BYE") {
            return Err(ImapSyncError::ProtocolError("IMAP server closed the session"));
        }
        let mut literal = None;
        if let Some(length) = text.strip_suffix('}').and_then(|s| s.rsplit_once('{')).map(|(_, n)| n) {
            let length = length.strip_suffix('+').unwrap_or(length);
            let invalid = ImapSyncError::ProtocolError("invalid IMAP literal length");
            if !length.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid);
            }
            let length = length.parse::<usize>().map_err(|_| invalid)?;
            if length > MAX_LITERAL_BYTES {
                return Err(ImapSyncError::ProtocolError("IMAP literal exceeds 64 MiB"));
            }
            let mut bytes = vec![0; length];
            socket.read_exact(&mut bytes).await.map_err(|_| ImapSyncError::ProtocolError("IMAP literal read failed"))?;
            text.push(' ');
            text.push_str(&line(socket).await?);
            literal = Some(bytes);
        }
        response(&text, literal.as_deref())?;
    }
}

fn quoted_body(value: &str) -> Result<(Cow<'_, [u8]>, &str), ImapSyncError> {
    let fail = ImapSyncError::FetchFailed;
    let bytes = value.as_bytes();
    let mut unescaped = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        match byte {
            b'"' => {
                let body = if start == 0 {
                    Cow::Borrowed(&bytes[..i])
                } else {
                    unescaped.extend_from_slice(&bytes[start..i]);
                    Cow::Owned(unescaped)
                };
                let tail = &value[i + 1..];
                if !tail.is_empty() && !tail.starts_with(|c: char| c.is_ascii_whitespace()) {
                    return Err(fail);
                }
                return Ok((body, tail.trim_start()));
            }
            b'\\' => {
                unescaped.extend_from_slice(&bytes[start..i]);
                i += 1;
                let escaped = *bytes.get(i).filter(|b| matches!(b, b'\\' | b'"')).ok_or(fail)?;
                unescaped.push(escaped);
                start = i + 1;
            }
            b'\0' | b'\r' | b'\n' => return Err(fail),
            _ => {}
        }
        i += 1;
    }
    Err(fail)
}

type ParsedFetchItem<'a> = (u32, bool, Cow<'a, [u8]>);

fn fetch_body<'a>(line: &'a str, literal: Option<&'a [u8]>) -> Result<Option<ParsedFetchItem<'a>>, ImapSyncError> {
    let Some((head, attributes)) = line.split_once('(') else { return Ok(None) };
    let mut head = head.split_ascii_whitespace();
    if head.next() != Some("*")
        || !head.next().is_some_and(|seq| seq.parse::<u32>().is_ok())
        || !head.next().is_some_and(|kind| kind.eq_ignore_ascii_case("FETCH"))
        || head.next().is_some()
    {
        return Ok(None);
    }
    let fail = ImapSyncError::FetchFailed;
    let mut rest = attributes.trim_end().strip_suffix(')').ok_or(fail)?.trim();
    let mut uid = None;
    let mut seen = false;
    let mut body = None;
    while !rest.is_empty() {
        let (key, value) = rest.split_once(|c: char| c.is_ascii_whitespace()).ok_or(fail)?;
        rest = value.trim_start();
        if key.eq_ignore_ascii_case("FLAGS") {
            let (flags, tail) = rest.strip_prefix('(').and_then(|list| list.split_once(')')).ok_or(fail)?;
            seen = flags.split_ascii_whitespace().any(|flag| flag.eq_ignore_ascii_case("\\Seen"));
            rest = tail.trim_start();
            continue;
        }
        if key.eq_ignore_ascii_case("BODY[]")
            && let Some(value) = rest.strip_prefix('"')
        {
            let (raw, tail) = quoted_body(value)?;
            body = Some(raw);
            rest = tail;
            continue;
        }
        let end = rest.find(|c: char| c.is_ascii_whitespace()).unwrap_or(rest.len());
        let (value, tail) = rest.split_at(end);
        rest = tail.trim_start();
        if key.eq_ignore_ascii_case("UID") {
            uid = Some(value.parse::<u32>().map_err(|_| fail)?);
        } else if key.eq_ignore_ascii_case("BODY[]") {
            // NIL is an absent body, not an empty message. Fail the page so its UID is retried.
            if !value.starts_with('{') || !value.ends_with('}') {
                return Err(fail);
            }
            body = Some(Cow::Borrowed(literal.ok_or(fail)?));
        }
    }
    // Unsolicited FETCH flag updates carry no body and do not satisfy a UID.
    body.map(|raw| Ok((uid.ok_or(fail)?, seen, raw))).transpose()
}

/// Fetch a bounded page per folder. Persist the returned cursor only after saving all messages.
/// `archive` receives the original bytes before they are discarded.
pub async fn sync_imap(
    connection: &Connection<'_>,
    folders: &[String],
    cursor: &Value,
    mut archive: impl FnMut(&MailMessageIn, &[u8]) -> io::Result<Option<String>> + Send,
) -> Result<(Vec<MailMessageIn>, Value), ImapSyncError> {
    validate_transport(connection.host, connection.tls)
        .map_err(|_| ImapSyncError::InvalidConfig("plain IMAP requires an explicit loopback host"))?;
    if folders.len() > 16 || folders.iter().any(|f| f.is_empty() || f.len() > 1024) {
        return Err(ImapSyncError::InvalidConfig("IMAP folder list exceeds limits or contains an empty folder"));
    }
    let mut cursors: BTreeMap<String, FolderCursor> = if cursor.is_null() {
        BTreeMap::new()
    } else {
        serde_json::from_value(cursor.clone()).map_err(|_| ImapSyncError::InvalidConfig("invalid IMAP cursor"))?
    };
    let mut messages = Vec::new();
    let mut confirmed = 0;
    let started = Instant::now();
    let result = timeout(SYNC_TIMEOUT, async {
        let host = connection.host;
        let port = connection.port;
        let tcp = if connection.tls == TlsMode::Plain && host == "localhost" {
            match TcpStream::connect(("127.0.0.1", port)).await {
                Ok(socket) => socket,
                Err(_) => TcpStream::connect(("::1", port)).await.map_err(|_| ImapSyncError::ConnectionFailed)?,
            }
        } else {
            TcpStream::connect((host, port)).await.map_err(|_| ImapSyncError::ConnectionFailed)?
        };
        let socket: Box<dyn Stream> = Box::new(tcp);
        let mut socket = BufReader::new(if connection.tls == TlsMode::Tls { tls(socket, host).await? } else { socket });
        let mut sequence = 0;
        let greeting = line(&mut socket).await.map_err(|_| ImapSyncError::ServerGreetingFailed)?;
        if !greeting.to_ascii_uppercase().starts_with("* OK") {
            return Err(ImapSyncError::ServerGreetingFailed);
        }
        if connection.tls == TlsMode::Starttls {
            command(&mut socket, &mut sequence, "STARTTLS", ImapSyncError::StarttlsFailed, |_, _| Ok(())).await?;
            if !socket.buffer().is_empty() {
                return Err(ImapSyncError::StarttlsFailed);
            }
            socket = BufReader::new(tls(socket.into_inner(), host).await?);
        }
        command(
            &mut socket,
            &mut sequence,
            &format!("LOGIN {} {}", quote(connection.username)?, quote(connection.password)?),
            ImapSyncError::AuthenticationFailed,
            |_, _| Ok(()),
        )
        .await?;
        'folders: for folder in folders {
            let mut validity = None;
            command(&mut socket, &mut sequence, &format!("SELECT {}", quote(folder)?), ImapSyncError::FolderSelectionFailed, |line, _| {
                if let Some(value) = line
                    .to_ascii_uppercase()
                    .split_once("[UIDVALIDITY ")
                    .and_then(|(_, v)| v.split_once(']'))
                    .and_then(|(v, _)| v.parse::<u32>().ok())
                    .filter(|v| *v > 0)
                {
                    validity = Some(value);
                }
                Ok(())
            })
            .await?;
            let validity = validity.ok_or(ImapSyncError::FolderSelectionFailed)?;
            let cursor = cursors.entry(folder.clone()).or_default();
            if cursor.uidvalidity != validity {
                *cursor = FolderCursor { uidvalidity: validity, last_uid: 0 };
            }
            let Some(start) = cursor.last_uid.checked_add(1) else { continue };
            let mut uids = BTreeSet::new();
            command(&mut socket, &mut sequence, &format!("UID SEARCH UID {start}:*"), ImapSyncError::SearchFailed, |line, _| {
                let mut fields = line.split_ascii_whitespace();
                if fields.next() == Some("*") && fields.next().is_some_and(|s| s.eq_ignore_ascii_case("SEARCH")) {
                    for uid in fields {
                        let uid: u32 = uid.parse().map_err(|_| ImapSyncError::SearchFailed)?;
                        if uid >= start {
                            uids.insert(uid);
                            // ponytail: one bounded page per folder; repeat sync to drain large mailboxes.
                            if uids.len() > 50 {
                                uids.pop_last();
                            }
                        }
                    }
                }
                Ok(())
            })
            .await?;
            while let Some(&last) = uids.iter().take(FETCH_GROUP).next_back() {
                let set = uids.range(..=last).map(ToString::to_string).collect::<Vec<_>>().join(",");
                command(
                    &mut socket,
                    &mut sequence,
                    &format!("UID FETCH {set} (UID FLAGS BODY.PEEK[])"),
                    ImapSyncError::FetchFailed,
                    |line, raw| {
                        let Some((uid, seen, raw)) = fetch_body(line, raw)? else { return Ok(()) };
                        if uid > last || !uids.remove(&uid) {
                            return Err(ImapSyncError::FetchFailed);
                        }
                        let mut message = if raw.is_empty() {
                            MailMessageIn {
                                folder: folder.clone(),
                                content_sha256: Some(hex::encode(Sha256::digest(&raw))),
                                ..Default::default()
                            }
                        } else {
                            parse_bounded_eml(&raw, folder).map_err(|_| ImapSyncError::MessageParseFailed)?
                        };
                        message.is_read = seen;
                        message.imap_location =
                            Some(MailImapLocationIn { folder: folder.clone(), uidvalidity: validity.into(), uid: uid.into() });
                        message.raw_path = archive(&message, &raw).map_err(|_| ImapSyncError::ArchiveFailed)?;
                        messages.push(message);
                        Ok(())
                    },
                )
                .await?;
                if uids.first().is_some_and(|&uid| uid <= last) {
                    // A concurrent expunge can cause this; retry SEARCH on the next run.
                    return Err(ImapSyncError::FetchFailed);
                }
                cursor.last_uid = last;
                confirmed = messages.len();
                if started.elapsed() >= PAGE_BUDGET {
                    break 'folders;
                }
            }
        }
        Ok(())
    })
    .await;
    match result {
        Ok(result) => result?,
        Err(_) if confirmed == 0 => return Err(ImapSyncError::TimedOut),
        // A cancelled FETCH can contain out-of-order bodies without a tagged OK.
        // Retry the entire unfinished group, never advance past a missing UID.
        Err(_) => messages.truncate(confirmed),
    }
    let cursors = serde_json::to_value(cursors).map_err(|_| ImapSyncError::ProtocolError("cannot encode IMAP cursor"))?;
    Ok((messages, cursors))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_nstrings_distinguish_absence_and_decode_quoted_escapes() {
        assert!(matches!(fetch_body("* 1 FETCH (UID 42 BODY[] NIL)", None), Err(ImapSyncError::FetchFailed)));
        for (line, literal) in [(r#"* 1 FETCH (UID 42 BODY[] "")"#, None), ("* 1 FETCH (UID 42 BODY[] {0} )", Some(&[][..]))] {
            assert!(fetch_body(line, literal).unwrap().unwrap().2.is_empty());
        }
        let (uid, seen, raw) = fetch_body(r#"* 1 FETCH (BODY[] "text \"quoted\" \\ slash" UID 42 FLAGS (\Seen))"#, None).unwrap().unwrap();
        assert_eq!((uid, seen, raw.as_ref()), (42, true, &b"text \"quoted\" \\ slash"[..]));
        assert!(fetch_body(r#"* 1 FETCH (UID 42 BODY[] "invalid \q")"#, None).is_err());
    }
}
