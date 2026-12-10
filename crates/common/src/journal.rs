//! Checksum-framed journal with atomic single-record checkpoints. Each append is synced
//! before return. Incomplete EOF frames are truncated on open. A complete frame with a
//! bad checksum is rejected, including at EOF: corruption is never silently treated as
//! a clean log.
mod background;

use crate::diagnostics::{Diagnostics, SLOW_SYNC};
use anyhow::{bail, Result};
use background::{
    temporary_path, CheckpointWorker, PreparationFailure, Prepared, FINAL_TAIL_BYTES,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{atomic::Ordering, mpsc::TryRecvError, Arc},
};

const MAX_RECORD: usize = 64 * 1024 * 1024;
const RETAINED_FRAME_CAPACITY: usize = 4 * 1024 * 1024;
#[derive(Debug)]
pub struct Journal {
    path: PathBuf,
    file: File,
    frame: Vec<u8>,
    poisoned: bool,
    durable_end: u64,
    background: Option<Box<CheckpointWorker>>,
    checkpoint_started: u64,
    checkpoint_published: u64,
    checkpoint_abandoned: u64,
    checkpoint_abandonment_reasons: BTreeMap<&'static str, u64>,
    checkpoint_max_age_ns: u64,
    checkpoint_skipped_pending: u64,
    pub diagnostics: Diagnostics,
    pub syncs: u64,
    pub bytes: u64,
}
impl Journal {
    pub fn open<T: DeserializeOwned>(path: &Path) -> Result<(Self, Vec<T>)> {
        let existed = path.exists();
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        if !existed {
            f.sync_all()?;
            if let Some(p) = path.parent() {
                File::open(p)?.sync_all()?;
            }
        }
        let length = f.metadata()?.len();
        let mut valid = 0u64;
        let mut records = Vec::new();
        let mut bytes = Vec::new();
        while valid < length {
            if length - valid < 8 {
                break;
            }
            let mut header = [0; 8];
            f.read_exact(&mut header)?;
            let size = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let checksum = u32::from_be_bytes(header[4..].try_into().unwrap());
            if size == 0
                && header.iter().all(|byte| *byte == 0)
                && zero_filled(&mut f, length - valid - 8)?
            {
                // A killed append can leave its newly allocated EOF extent
                // visible as zeros even though no frame bytes reached storage.
                // Prior appends are serialized and synced before the next starts,
                // so this is the incomplete current append, not a valid record.
                break;
            }
            if size == 0 || size > MAX_RECORD {
                bail!("invalid journal record length at {valid}");
            }
            if length - valid - 8 < size as u64 {
                break;
            }
            bytes.resize(size, 0);
            f.read_exact(&mut bytes)?;
            if crc32(&bytes) != checksum {
                bail!("journal checksum mismatch at {valid}");
            }
            records.push(serde_json::from_slice(&bytes)?);
            clear_frame(&mut bytes);
            valid += 8 + size as u64;
        }
        if valid < length {
            f.set_len(valid)?;
            f.sync_all()?;
        }
        f.seek(SeekFrom::Start(valid))?;
        match fs::remove_file(temporary_path(path)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok((
            Self {
                path: path.to_path_buf(),
                file: f,
                frame: Vec::new(),
                poisoned: false,
                durable_end: valid,
                background: None,
                checkpoint_started: 0,
                checkpoint_published: 0,
                checkpoint_abandoned: 0,
                checkpoint_abandonment_reasons: BTreeMap::new(),
                checkpoint_max_age_ns: 0,
                checkpoint_skipped_pending: 0,
                diagnostics: Diagnostics::default(),
                syncs: 0,
                bytes: 0,
            },
            records,
        ))
    }
    pub fn append<T: Serialize + ?Sized>(&mut self, record: &T) -> Result<()> {
        if self.poisoned {
            bail!("application journal is poisoned after failed checkpoint publication");
        }
        self.poll_checkpoint()?;
        let started = self.diagnostics.start();
        debug_assert!(self.frame.is_empty());
        self.frame.resize(8, 0);
        if let Err(error) = serde_json::to_writer(&mut self.frame, record) {
            clear_frame(&mut self.frame);
            return Err(error.into());
        }
        let payload_len = self.frame.len() - 8;
        if payload_len == 0 || payload_len > MAX_RECORD {
            clear_frame(&mut self.frame);
            bail!("journal record exceeds limit");
        }
        let checksum = crc32(&self.frame[8..]);
        self.frame[..4].copy_from_slice(&(payload_len as u32).to_be_bytes());
        self.frame[4..8].copy_from_slice(&checksum.to_be_bytes());
        self.diagnostics.elapsed("journal_encode_ns", started);
        let started = self.diagnostics.start();
        let frame_len = self.frame.len();
        self.poisoned = true;
        let write_result = self.file.write_all(&self.frame);
        clear_frame(&mut self.frame);
        write_result?;
        self.diagnostics.elapsed("journal_write_ns", started);
        let started = self.diagnostics.start();
        let preparing = self.diagnostics.raft_snapshot_preparing();
        let trace = self.diagnostics.durability_trace();
        let span = trace.start();
        self.file.sync_data()?;
        let slow_span = span.and_then(|(at, clock)| {
            let elapsed = clock.elapsed();
            (elapsed >= SLOW_SYNC).then_some((at, elapsed))
        });
        if preparing {
            self.diagnostics
                .elapsed("journal_sync_during_raft_snapshot_preparation_ns", started);
        }
        self.diagnostics.elapsed("journal_sync_ns", started);
        if let Some((at, elapsed)) = slow_span {
            trace.report("application_append_sync", at, elapsed);
        }
        self.syncs += 1;
        self.bytes += frame_len as u64;
        self.durable_end += frame_len as u64;
        self.poisoned = false;
        if let Some(worker) = &self.background {
            worker
                .durable_end
                .store(self.durable_end, Ordering::Release);
        }
        Ok(())
    }

    pub(crate) fn start_checkpoint(&mut self, payload: Arc<Vec<u8>>) -> Result<()> {
        self.poll_checkpoint()?;
        if self.background.is_none() {
            match CheckpointWorker::start(
                &self.path,
                payload,
                self.durable_end,
                self.diagnostics.clone(),
            ) {
                Ok(worker) => {
                    self.background = Some(Box::new(worker));
                    self.checkpoint_started += 1;
                }
                Err(_) => self.abandon_checkpoint("start_failed"),
            }
        } else {
            self.checkpoint_skipped_pending += 1;
        }
        Ok(())
    }

    fn abandon_checkpoint(&mut self, reason: &'static str) {
        self.checkpoint_abandoned += 1;
        *self
            .checkpoint_abandonment_reasons
            .entry(reason)
            .or_default() += 1;
    }

    pub(crate) fn invalidate_checkpoint(&self) {
        if let Some(worker) = &self.background {
            worker.cancelled.store(true, Ordering::Release);
        }
    }

    pub(crate) fn checkpoint_stats(&self) -> serde_json::Value {
        serde_json::json!({
            "started": self.checkpoint_started,
            "published": self.checkpoint_published,
            "abandoned": self.checkpoint_abandoned,
            "abandonment_reasons": self.checkpoint_abandonment_reasons,
            "skipped_pending": self.checkpoint_skipped_pending,
            "max_candidate_age_ns": self.checkpoint_max_age_ns,
            "pending_age_ns": self.background.as_ref()
                .filter(|worker| worker.awaiting_preparation())
                .map(|worker| worker.started_at.elapsed().as_nanos()).unwrap_or(0),
        })
    }

    pub(crate) fn poll_checkpoint(&mut self) -> Result<()> {
        let Some(mut worker) = self.background.take() else {
            return Ok(());
        };
        if !worker.awaiting_preparation() {
            if !worker.stopped() {
                self.background = Some(worker);
            }
            return Ok(());
        }
        let prepared = match worker.ready.try_recv() {
            Ok(result) => result.map_err(|error| match error {
                PreparationFailure::Cancelled => "superseded",
                PreparationFailure::CopyBudget => "background_copy_budget",
                PreparationFailure::Io => "background_io",
            }),
            Err(TryRecvError::Empty) => {
                self.background = Some(worker);
                return Ok(());
            }
            Err(TryRecvError::Disconnected) => Err("worker_disconnected"),
        };
        let age = worker
            .started_at
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        self.checkpoint_max_age_ns = self.checkpoint_max_age_ns.max(age);
        self.diagnostics
            .observe("journal_checkpoint_candidate_age_ns", age);
        let result = match prepared {
            Ok(prepared) if !worker.cancelled.load(Ordering::Acquire) => {
                let started = self.diagnostics.start();
                let result = self.publish_prepared(prepared, CheckpointFailure::None);
                self.diagnostics
                    .elapsed("journal_checkpoint_foreground_ns", started);
                result
            }
            Ok(_) => {
                self.abandon_checkpoint("superseded");
                Ok(None)
            }
            Err(reason) => {
                self.abandon_checkpoint(reason);
                Ok(None)
            }
        };
        match result {
            Ok(files) => {
                if files.is_some() {
                    self.checkpoint_published += 1;
                }
                worker.finish(files);
                self.background = Some(worker);
                Ok(())
            }
            Err(error) => {
                worker.finish(None);
                self.background = Some(worker);
                Err(error)
            }
        }
    }

    fn publish_prepared(
        &mut self,
        mut prepared: Prepared,
        failure: CheckpointFailure,
    ) -> Result<Option<(File, File)>> {
        if self.poisoned {
            bail!("application journal is poisoned");
        }
        let Some(final_bytes) = self.durable_end.checked_sub(prepared.copied_through) else {
            self.abandon_checkpoint("durable_offset_regressed");
            return Ok(None);
        };
        self.diagnostics
            .observe("journal_checkpoint_final_tail_bytes", final_bytes);
        if final_bytes > FINAL_TAIL_BYTES {
            self.abandon_checkpoint("final_tail_budget");
            return Ok(None);
        }
        if final_bytes != 0 {
            let started = self.diagnostics.start();
            if prepared.copy_through(self.durable_end).is_err() {
                self.abandon_checkpoint("final_copy_io");
                return Ok(None);
            }
            self.diagnostics
                .elapsed("journal_checkpoint_final_copy_ns", started);
            self.diagnostics
                .elapsed("journal_checkpoint_write_ns", started);
            let started = self.diagnostics.start();
            if prepared.destination.sync_all().is_err() {
                self.abandon_checkpoint("final_sync_io");
                return Ok(None);
            }
            self.diagnostics
                .elapsed("journal_checkpoint_final_sync_ns", started);
            self.diagnostics
                .elapsed("journal_checkpoint_sync_ns", started);
        }

        if failure == CheckpointFailure::AfterTemporarySync {
            bail!("injected failure before background checkpoint rename");
        }
        // The sync above fences the captured snapshot and every acknowledged
        // append through the exclusive writer's current durable boundary.
        self.poisoned = true;
        let started = self.diagnostics.start();
        fs::rename(temporary_path(&self.path), &self.path)?;
        if failure == CheckpointFailure::AfterRename {
            bail!("injected failure after background checkpoint rename");
        }
        if let Some(parent) = self.path.parent() {
            File::open(parent)?.sync_all()?;
        }
        self.diagnostics
            .elapsed("journal_checkpoint_publish_ns", started);
        let old = std::mem::replace(&mut self.file, prepared.destination);
        self.durable_end = prepared.file_bytes;
        self.poisoned = false;
        self.syncs += 1 + u64::from(final_bytes != 0);
        self.bytes += prepared.file_bytes;
        Ok(Some((old, prepared.source)))
    }

    /// Replaces all prior records with one already-encoded record.
    ///
    /// The temporary file is synced before rename and the parent directory is
    /// synced before this writer resumes. Any failure poisons the current
    /// writer; reopening uses only the authoritative path and never the temp.
    pub fn checkpoint_payload(&mut self, payload: &[u8]) -> Result<()> {
        self.invalidate_checkpoint();
        self.checkpoint_payload_inner(payload, CheckpointFailure::None)
    }

    pub(crate) fn physical_len(&self) -> Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn checkpoint_payload_inner(
        &mut self,
        payload: &[u8],
        failure: CheckpointFailure,
    ) -> Result<()> {
        if self.poisoned {
            bail!("application journal is poisoned after failed checkpoint publication");
        }
        if payload.is_empty() || payload.len() > MAX_RECORD {
            bail!("journal checkpoint record exceeds limit");
        }
        debug_assert!(self.frame.is_empty());
        let mut header = [0; 8];
        header[..4].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        header[4..].copy_from_slice(&crc32(payload).to_be_bytes());
        let frame_len = header.len() + payload.len();
        let temporary = checkpoint_path(&self.path);
        self.poisoned = true;

        let started = self.diagnostics.start();
        let result = (|| -> Result<File> {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&header)?;
            file.write_all(payload)?;
            self.diagnostics
                .elapsed("journal_checkpoint_write_ns", started);

            let started = self.diagnostics.start();
            file.sync_all()?;
            self.diagnostics
                .elapsed("journal_checkpoint_sync_ns", started);
            if failure == CheckpointFailure::AfterTemporarySync {
                bail!("injected failure after application checkpoint sync");
            }

            let started = self.diagnostics.start();
            fs::rename(&temporary, &self.path)?;
            if failure == CheckpointFailure::AfterRename {
                bail!("injected failure after application checkpoint rename");
            }
            if let Some(parent) = self.path.parent() {
                File::open(parent)?.sync_all()?;
            }
            self.diagnostics
                .elapsed("journal_checkpoint_publish_ns", started);

            let mut reopened = OpenOptions::new().read(true).write(true).open(&self.path)?;
            reopened.seek(SeekFrom::End(0))?;
            Ok(reopened)
        })();
        let reopened = result?;
        self.file = reopened;
        self.durable_end = frame_len as u64;
        self.poisoned = false;
        self.syncs = self.syncs.saturating_add(1);
        self.bytes = self.bytes.saturating_add(frame_len as u64);
        Ok(())
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckpointFailure {
    None,
    AfterTemporarySync,
    AfterRename,
}

fn checkpoint_path(path: &Path) -> PathBuf {
    let mut value = OsString::from(path.as_os_str());
    value.push(".checkpoint.tmp");
    PathBuf::from(value)
}

fn clear_frame(frame: &mut Vec<u8>) {
    if frame.capacity() > RETAINED_FRAME_CAPACITY {
        *frame = Vec::new();
    } else {
        frame.clear();
    }
}

fn zero_filled(file: &mut File, mut remaining: u64) -> Result<bool> {
    let mut buffer = [0u8; 8192];
    while remaining != 0 {
        let length = remaining.min(buffer.len() as u64) as usize;
        file.read_exact(&mut buffer[..length])?;
        if buffer[..length].iter().any(|byte| *byte != 0) {
            return Ok(false);
        }
        remaining -= length as u64;
    }
    Ok(true)
}

pub fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}
#[cfg(test)]
#[path = "journal_test.rs"]
mod tests;
