//! Wall-clock intervals for correlating preparation and sync across replicas.

use std::{
    io::Write,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const SLOW_IO: Duration = Duration::from_millis(2);

#[derive(Clone, Copy, Debug, Default)]
pub struct DurabilityTrace {
    node_id: Option<u64>,
}

impl DurabilityTrace {
    pub fn new(node_id: u64, enabled: bool) -> Self {
        Self {
            node_id: enabled.then_some(node_id),
        }
    }

    pub fn enabled(self) -> bool {
        self.node_id.is_some()
    }

    pub fn start(self) -> Option<(SystemTime, Instant)> {
        self.enabled().then(|| (SystemTime::now(), Instant::now()))
    }

    pub fn report_slow(self, kind: &'static str, span: Option<(SystemTime, Instant)>) {
        if let Some((at, clock)) = span {
            let elapsed = clock.elapsed();
            if elapsed >= SLOW_IO {
                self.report(kind, at, elapsed);
            }
        }
    }

    pub fn report(self, kind: &'static str, at: SystemTime, elapsed: Duration) {
        let Some(node) = self.node_id else { return };
        let Ok(start) = at.duration_since(UNIX_EPOCH) else {
            return;
        };
        let start = start.as_nanos();
        let end = start + elapsed.as_nanos();
        let row = serde_json::json!({
            "node": node, "kind": kind,
            "process_id": std::process::id(),
            "thread_id": native_thread_id(),
            "start_unix_ns": start, "end_unix_ns": end,
        });
        let line = format!("durability-span {row}\n");
        let _ = std::io::stderr().lock().write_all(line.as_bytes());
    }
}

#[cfg(target_os = "linux")]
fn native_thread_id() -> Option<u32> {
    thread_local! {
        static TID: Option<u32> = std::fs::read_link("/proc/thread-self")
            .ok()
            .and_then(|path| path.file_name()?.to_str()?.parse().ok());
    }
    TID.with(|tid| *tid)
}

#[cfg(not(target_os = "linux"))]
fn native_thread_id() -> Option<u32> {
    None
}

#[derive(Clone, Copy, Debug)]
pub enum BulkPreparation {
    Raft,
    Application,
}

impl BulkPreparation {
    pub(super) fn permit_wait_metric(self) -> &'static str {
        match self {
            Self::Raft => "raft_snapshot_permit_wait_ns",
            Self::Application => "application_checkpoint_permit_wait_ns",
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Raft => "raft_snapshot_prepare",
            Self::Application => "application_checkpoint_prepare",
        }
    }
}
