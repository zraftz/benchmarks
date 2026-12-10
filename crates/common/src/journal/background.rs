//! Prepare an ordinary snapshot frame and copy only the durable journal tail.

use super::{crc32, MAX_RECORD};
use crate::diagnostics::{BulkPreparation, Diagnostics};
use anyhow::{bail, Result};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    thread::{self, JoinHandle},
    time::Instant,
};

pub(super) const FINAL_TAIL_BYTES: u64 = 128 * 1024;
const COPY_LIMIT: u64 = 64 * 1024 * 1024;

pub(super) fn temporary_path(path: &Path) -> PathBuf {
    let mut name = OsString::from(path.as_os_str());
    name.push(".background-checkpoint.tmp");
    name.into()
}

#[derive(Debug)]
pub(super) struct Prepared {
    pub destination: File,
    pub source: File,
    pub copied_through: u64,
    pub file_bytes: u64,
}

impl Prepared {
    pub fn copy_through(&mut self, target: u64) -> Result<()> {
        let remaining = target
            .checked_sub(self.copied_through)
            .ok_or_else(|| anyhow::anyhow!("application journal durable end regressed"))?;
        if io::copy(
            &mut (&mut self.source).take(remaining),
            &mut self.destination,
        )? != remaining
        {
            bail!("application checkpoint source ended before its durable offset");
        }
        self.copied_through = target;
        self.file_bytes += remaining;
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum PreparationFailure {
    Cancelled,
    CopyBudget,
    Io,
}

impl From<io::Error> for PreparationFailure {
    fn from(_: io::Error) -> Self {
        Self::Io
    }
}

#[derive(Debug)]
pub(super) struct CheckpointWorker {
    pub durable_end: Arc<AtomicU64>,
    pub cancelled: Arc<AtomicBool>,
    pub ready: mpsc::Receiver<Result<Prepared, PreparationFailure>>,
    pub started_at: Instant,
    close_files: Option<mpsc::Sender<(File, File)>>,
    thread: Option<JoinHandle<()>>,
}

impl CheckpointWorker {
    pub fn start(
        path: &Path,
        payload: Arc<Vec<u8>>,
        start: u64,
        diagnostics: Diagnostics,
    ) -> Result<Self> {
        if payload.is_empty() || payload.len() > MAX_RECORD {
            bail!("journal checkpoint record exceeds limit");
        }
        // Open an independent cursor under the application's writer fence.
        let source = File::open(path)?;
        let path = temporary_path(path);
        let durable_end = Arc::new(AtomicU64::new(start));
        let cancelled = Arc::new(AtomicBool::new(false));
        let (ready_sender, ready) = mpsc::channel();
        let (close_files, retired_files) = mpsc::channel();
        let worker_end = durable_end.clone();
        let worker_cancelled = cancelled.clone();
        let started_at = Instant::now();
        let thread = thread::Builder::new()
            .name("benchmark-app-checkpoint".to_owned())
            .spawn(move || {
                let result = diagnostics.prepare_bulk(BulkPreparation::Application, || {
                    if worker_cancelled.load(Ordering::Acquire) {
                        return Err(PreparationFailure::Cancelled);
                    }
                    prepare(
                        &path,
                        source,
                        &payload,
                        start,
                        &worker_end,
                        &worker_cancelled,
                        &diagnostics,
                    )
                });
                drop(payload);
                if ready_sender.send(result).is_ok() {
                    if let Ok(files) = retired_files.recv() {
                        drop(files);
                    }
                }
                // A successful publication renamed the temporary path already.
                let _ = fs::remove_file(path);
            })?;
        Ok(Self {
            durable_end,
            cancelled,
            ready,
            started_at,
            close_files: Some(close_files),
            thread: Some(thread),
        })
    }

    pub fn finish(&mut self, files: Option<(File, File)>) {
        if let (Some(sender), Some(files)) = (self.close_files.take(), files) {
            let _ = sender.send(files);
        }
    }

    pub fn awaiting_preparation(&self) -> bool {
        self.close_files.is_some()
    }

    pub fn stopped(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }
}

impl Drop for CheckpointWorker {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.finish(None);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn prepare(
    path: &Path,
    mut source: File,
    payload: &[u8],
    start: u64,
    durable_end: &AtomicU64,
    cancelled: &AtomicBool,
    diagnostics: &Diagnostics,
) -> Result<Prepared, PreparationFailure> {
    let mut destination = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)?;
    let started = diagnostics.start();
    destination.write_all(&(payload.len() as u32).to_be_bytes())?;
    destination.write_all(&crc32(payload).to_be_bytes())?;
    destination.write_all(payload)?;
    source.seek(SeekFrom::Start(start))?;
    let mut prepared = Prepared {
        destination,
        source,
        copied_through: start,
        file_bytes: 8 + payload.len() as u64,
    };
    // Each sampled boundary follows a successful append sync. A busy writer
    // can make this candidate stale; the owner can discard it at its fence.
    for _ in 0..4 {
        if cancelled.load(Ordering::Acquire) {
            return Err(PreparationFailure::Cancelled);
        }
        let end = durable_end.load(Ordering::Acquire);
        if end.saturating_sub(start) > COPY_LIMIT {
            return Err(PreparationFailure::CopyBudget);
        }
        if prepared.copied_through == end {
            break;
        }
        prepared
            .copy_through(end)
            .map_err(|_| PreparationFailure::Io)?;
    }
    diagnostics.elapsed("journal_checkpoint_background_write_ns", started);
    diagnostics.elapsed("journal_checkpoint_write_ns", started);
    let started = diagnostics.start();
    prepared.destination.sync_all()?;
    diagnostics.elapsed("journal_checkpoint_background_sync_ns", started);
    diagnostics.elapsed("journal_checkpoint_sync_ns", started);
    Ok(prepared)
}
