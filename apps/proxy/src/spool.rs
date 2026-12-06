use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Seek, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use contracts::providers::{ActivityExchangeIn, CapturePolicy};
use serde::Serialize;
use uuid::Uuid;

const MAX_ENTRIES: usize = 4096;
const MAX_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Serialize)]
pub(crate) struct Identity<'a> {
    pub hub_url: &'a str,
    pub source_host: &'a str,
    pub source_user: &'a str,
}

struct Disk {
    path: PathBuf,
    _lock: File,
}

pub(crate) struct Spool {
    disk: Option<Disk>,
    dirty: bool,
    rows: VecDeque<ActivityExchangeIn>,
    staged: VecDeque<ActivityExchangeIn>,
    bytes: u64,
    overflow_total: u64,
    write_errors_total: u64,
    max_entries: usize,
    max_bytes: u64,
}

impl Spool {
    pub(crate) fn memory() -> Self {
        Self {
            disk: None,
            dirty: false,
            rows: VecDeque::new(),
            staged: VecDeque::new(),
            bytes: 0,
            overflow_total: 0,
            write_errors_total: 0,
            max_entries: MAX_ENTRIES,
            max_bytes: MAX_BYTES,
        }
    }

    pub(crate) fn bind(&mut self, dir: &Path, identity: &Identity<'_>) -> Result<()> {
        if dir.as_os_str().is_empty() {
            return Ok(());
        }
        ensure!(self.disk.is_none(), "activity spool is already bound");
        let mut disk = Self::open(dir, identity, self.max_entries, self.max_bytes)?;
        while let Some(row) = self.rows.front().cloned() {
            match disk.try_append(row) {
                Ok(None) => {
                    self.rows.pop_front();
                }
                Ok(Some(_)) => {
                    // Disk backlog is currently full: bind anyway so hub_sync can drain disk,
                    // and retain remaining pre-bind rows in `staged` until space frees up.
                    disk.staged.append(&mut self.rows);
                    break;
                }
                Err(error) => {
                    self.bytes = self
                        .rows
                        .iter()
                        .map(|pending| serde_json::to_vec(pending).map(|line| line.len() as u64 + 1))
                        .sum::<std::result::Result<u64, _>>()
                        .unwrap_or(self.bytes);
                    return Err(error);
                }
            }
        }
        self.bytes = 0;
        *self = disk;
        Ok(())
    }

    pub(crate) fn open(dir: &Path, identity: &Identity<'_>, max_entries: usize, max_bytes: u64) -> Result<Self> {
        crate::config::private_dir(dir)?;
        let lock = OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).open(dir.join("activity-spool.lock"))?;
        lock.try_lock().with_context(|| format!("lock activity spool in {}", dir.display()))?;
        let path = dir.join("activity-spool.jsonl");
        let meta = dir.join("activity-spool.meta.json");
        let expected = serde_json::to_value(identity)?;
        let matches = match fs::read(&meta) {
            Ok(data) => serde_json::from_slice::<serde_json::Value>(&data).is_ok_and(|stored| stored == expected),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(error.into()),
        };
        if !matches {
            if path.try_exists()? {
                let quarantine = dir.join(format!("activity-spool.{}-{}.quarantined", Utc::now().timestamp_millis(), Uuid::new_v4()));
                // Replace the active file before renaming: no quarantine path ever contains raw captures.
                let mut redacted = Vec::new();
                for line in BufReader::new(File::open(&path)?).split(b'\n') {
                    // A corrupt or torn record cannot be safely preserved as metadata.
                    let Ok(mut row) = serde_json::from_slice::<ActivityExchangeIn>(&line?) else {
                        continue;
                    };
                    strip_expired(&mut row, DateTime::<Utc>::MAX_UTC);
                    serde_json::to_writer(&mut redacted, &row)?;
                    redacted.push(b'\n');
                }
                crate::config::write_private(&path, &redacted, true)?;
                fs::rename(&path, &quarantine)?;
                File::open(dir)?.sync_all()?;
                tracing::warn!(path = %quarantine.display(), "quarantined activity spool with missing or different identity");
            }
            crate::config::write_private(&meta, &serde_json::to_vec(&expected)?, true)?;
        }
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).mode(0o600).open(&path)?;
        ensure!(file.metadata()?.len() <= max_bytes, "activity spool exceeds its configured byte capacity");
        // Persist the directory entry before reporting successful appends.
        File::open(dir)?.sync_all()?;
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        let mut rows = VecDeque::new();
        let mut bytes = 0;
        while reader.read_until(b'\n', &mut line)? != 0 {
            if line.last() != Some(&b'\n') {
                // A crash mid-append can leave an unterminated record; keep every complete one.
                tracing::warn!(discarded_bytes = line.len(), "truncating incomplete activity spool tail");
                reader.get_ref().set_len(bytes)?;
                reader.get_ref().sync_all()?;
                break;
            }
            bytes += line.len() as u64;
            ensure!(bytes <= max_bytes && rows.len() < max_entries, "activity spool exceeds its configured capacity");
            rows.push_back(serde_json::from_slice(&line).context("decode activity spool record")?);
            line.clear();
        }
        let mut spool = Self {
            disk: Some(Disk { path, _lock: lock }),
            dirty: false,
            rows,
            staged: VecDeque::new(),
            bytes,
            overflow_total: 0,
            write_errors_total: 0,
            max_entries,
            max_bytes,
        };
        spool.purge_expired(Utc::now())?;
        Ok(spool)
    }

    pub(crate) fn rows(&self) -> &VecDeque<ActivityExchangeIn> {
        &self.rows
    }

    pub(crate) fn push(&mut self, row: ActivityExchangeIn) {
        self.flush_staged();
        if !self.staged.is_empty() {
            let rejected_bytes = serde_json::to_vec(&row).map_or(0, |line| line.len() as u64 + 1);
            self.record_overflow(rejected_bytes);
            return;
        }
        match self.try_append(row) {
            Ok(None) => {}
            Ok(Some(rejected_bytes)) => self.record_overflow(rejected_bytes),
            Err(error) => {
                self.write_errors_total += 1;
                tracing::error!(%error, activity_spool_write_errors_total = self.write_errors_total, "cannot persist proxy activity exchange");
            }
        }
    }

    fn record_overflow(&mut self, rejected_bytes: u64) {
        // Preserve the accepted backlog, including any batch currently in flight or staged.
        self.overflow_total += 1;
        tracing::warn!(
            activity_spool_overflow_total = self.overflow_total,
            activity_spool_entries = self.rows.len(),
            activity_spool_bytes = self.bytes,
            rejected_bytes,
            "activity spool full; rejecting newest exchange"
        );
    }

    /// Returns `Ok(None)` when stored, `Ok(Some(size))` when full, or `Err` on I/O failure.
    fn try_append(&mut self, mut row: ActivityExchangeIn) -> Result<Option<u64>> {
        strip_expired(&mut row, body_cutoff(Utc::now()));
        let mut line = serde_json::to_vec(&row)?;
        line.push(b'\n');
        let size = line.len() as u64;
        if self.rows.len() >= self.max_entries || size > self.max_bytes - self.bytes {
            return Ok(Some(size));
        }
        if let Some(disk) = &self.disk {
            let mut file = OpenOptions::new().append(true).open(&disk.path)?;
            // Heal a failed/partial prior append before writing the next record.
            if file.metadata()?.len() != self.bytes {
                file.set_len(self.bytes)?;
            }
            file.write_all(&line)?;
            file.sync_data()?;
        }
        self.bytes += size;
        self.rows.push_back(row);
        Ok(None)
    }

    fn flush_staged(&mut self) {
        while let Some(row) = self.staged.front().cloned() {
            match self.try_append(row) {
                Ok(None) => {
                    self.staged.pop_front();
                }
                Ok(Some(_)) => break,
                Err(error) => {
                    self.write_errors_total += 1;
                    tracing::error!(%error, activity_spool_write_errors_total = self.write_errors_total, "cannot flush staged activity exchange");
                    break;
                }
            }
        }
    }

    pub(crate) fn purge_expired(&mut self, now: DateTime<Utc>) -> Result<()> {
        let cutoff = body_cutoff(now);
        for row in &mut self.rows {
            self.dirty |= strip_expired(row, cutoff);
        }
        for row in &mut self.staged {
            strip_expired(row, cutoff);
        }
        if self.dirty {
            self.acknowledge(&BTreeMap::new())?;
            self.dirty = false;
        }
        // Retry any staged rows even when disk is empty or nothing expired.
        self.flush_staged();
        Ok(())
    }

    pub(crate) fn acknowledge(&mut self, batches: &BTreeMap<String, BTreeSet<String>>) -> Result<()> {
        let retain = |row: &ActivityExchangeIn| !batches.get(&row.provider_id).is_some_and(|ids| ids.contains(&row.source_exchange_id));
        let Some(disk) = &self.disk else {
            self.rows.retain(retain);
            self.bytes = self.rows.iter().map(|row| serde_json::to_vec(row).map(|line| line.len() as u64 + 1)).sum::<Result<_, _>>()?;
            return Ok(());
        };
        let dir = disk.path.parent().context("activity spool has no parent directory")?;
        let temp = dir.join(".activity-spool.tmp");
        // The exclusive writer lock makes a leftover compaction file safe to discard.
        match fs::remove_file(&temp) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let file = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temp)?;
        let result = (|| -> Result<u64> {
            let mut writer = BufWriter::new(file);
            for row in self.rows.iter().filter(|row| retain(row)) {
                serde_json::to_writer(&mut writer, row)?;
                writer.write_all(b"\n")?;
            }
            let bytes = writer.stream_position()?;
            writer.flush()?;
            writer.get_ref().sync_all()?;
            fs::rename(&temp, &disk.path)?;
            Ok(bytes)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        self.bytes = result?;
        self.rows.retain(retain);
        // If this fails, RAM still matches the renamed file; a crash can replay an older file safely.
        File::open(dir)?.sync_all()?;
        self.flush_staged();
        Ok(())
    }
}

fn body_cutoff(now: DateTime<Utc>) -> DateTime<Utc> {
    // The local spool has its own cap; the Hub independently applies its configured policy.
    now - TimeDelta::days(i64::from(CapturePolicy::default().body_retention_days))
}

fn strip_expired(row: &mut ActivityExchangeIn, cutoff: DateTime<Utc>) -> bool {
    let mut changed = row.occurred_at <= cutoff && row.searchable_text.take().is_some();
    for attempt in &mut row.attempts {
        if attempt.finished_at.unwrap_or(row.occurred_at) <= cutoff {
            changed |= attempt.captured_body.take().is_some();
        }
    }
    changed
}

#[cfg(test)]
impl std::ops::Deref for Spool {
    type Target = VecDeque<ActivityExchangeIn>;

    fn deref(&self) -> &Self::Target {
        self.rows()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str) -> ActivityExchangeIn {
        serde_json::from_value(serde_json::json!({
            "source_exchange_id": id,
            "source": "proxy",
            "client": "spool-test",
            "provider_id": "codex",
            "requested_model": "gpt-6",
            "effective_model": "gpt-6",
            "outcome": "ok",
            "occurred_at": Utc::now()
        }))
        .unwrap()
    }

    #[test]
    fn bind_retains_pre_bind_rows_when_disk_is_full_and_flushes_after_ack() {
        let dir = std::env::temp_dir().join(format!("fleetix-spool-s48-{}", Uuid::new_v4()));
        let identity = Identity { hub_url: "https://hub.example", source_host: "atlas", source_user: "can" };
        {
            let mut initial = Spool::open(&dir, &identity, 1, MAX_BYTES).unwrap();
            initial.push(row("disk-1"));
            assert_eq!(initial.rows().len(), 1);
        }
        let mut mem = Spool::memory();
        mem.max_entries = 1;
        mem.push(row("mem-2"));
        assert_eq!(mem.rows().len(), 1);

        // Disk is already at max_entries=1; bind must succeed so hub_sync can drain disk-1,
        // while retaining mem-2 in staged without counting an overflow drop.
        mem.bind(&dir, &identity).unwrap();
        assert_eq!(mem.rows().iter().map(|r| r.source_exchange_id.as_str()).collect::<Vec<_>>(), ["disk-1"]);
        assert_eq!(mem.staged.len(), 1);
        assert_eq!(mem.overflow_total, 0);

        // New arrivals must not starve the waiting staged head and DO count as overflow.
        mem.push(row("new-3"));
        assert_eq!(mem.overflow_total, 1);
        assert_eq!(mem.staged.len(), 1);

        let mut ack = BTreeMap::new();
        ack.insert("codex".into(), BTreeSet::from(["disk-1".into()]));
        mem.acknowledge(&ack).unwrap();
        assert!(mem.staged.is_empty());
        assert_eq!(mem.rows().iter().map(|r| r.source_exchange_id.as_str()).collect::<Vec<_>>(), ["mem-2"]);

        // Simulate staged row stranded while disk is empty; purge_expired retries flush_staged.
        let mut ack2 = BTreeMap::new();
        ack2.insert("codex".into(), BTreeSet::from(["mem-2".into()]));
        mem.acknowledge(&ack2).unwrap();
        assert!(mem.rows().is_empty());
        mem.staged.push_back(row("stranded-4"));
        mem.purge_expired(Utc::now()).unwrap();
        assert!(mem.staged.is_empty());
        assert_eq!(mem.rows().iter().map(|r| r.source_exchange_id.as_str()).collect::<Vec<_>>(), ["stranded-4"]);

        drop(mem);
        let reopened = Spool::open(&dir, &identity, 1, MAX_BYTES).unwrap();
        assert_eq!(reopened.rows().iter().map(|r| r.source_exchange_id.as_str()).collect::<Vec<_>>(), ["stranded-4"]);
        let _ = fs::remove_dir_all(&dir);
    }
}
