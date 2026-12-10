//! Shared *benchmark embedding*, not a production Raft transport or database.
//! Every adapter uses the same framed client protocol and durable application journal.
pub mod actor;
pub mod application;
pub mod apply_worker;
pub mod diagnostics;
pub mod journal;
pub mod model;
pub mod net;

use anyhow::{bail, Context, Result};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    path::PathBuf,
};

pub const FRAME_LIMIT: usize = 8 * 1024 * 1024;
pub const CONTRACT: &str = "durable-log+durable-application-v1/logged-reads";
pub const HEARTBEAT_TICKS: u64 = 5;
pub const ELECTION_TICKS: u64 = 50;
pub const APPEND_BYTES: usize = 512 * 1024;
pub const DEFAULT_MAX_INFLIGHT_APPENDS: usize = 8;
pub const CLIENT_TIMEOUT_MS: u64 = 10_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub id: u64,
    pub cluster: String,
    pub client: String,
    pub peer: String,
    pub peers: BTreeMap<u64, String>,
    pub data_dir: PathBuf,
    #[serde(default = "tick_ms")]
    pub tick_ms: u64,
    #[serde(default = "capacity")]
    pub capacity: usize,
    #[serde(default = "batch_size")]
    pub batch_size: usize,
    #[serde(default)]
    pub proposal_batch_wait_us: u64,
    #[serde(default = "peer_batch_size")]
    pub peer_batch_size: usize,
    #[serde(default)]
    pub diagnostics: bool,
    #[serde(default)]
    pub ordered_apply: bool,
    #[serde(default)]
    pub peer_message_stream: bool,
    #[serde(default)]
    pub pipelined_durability: bool,
    #[serde(default = "max_speculative_proposals")]
    pub max_speculative_proposals: usize,
    #[serde(default = "max_inflight_appends")]
    pub max_inflight_appends: usize,
    #[serde(default)]
    pub max_inflight_bytes: Option<usize>,
    #[serde(default)]
    pub combine_peer_proposals: bool,
    #[serde(default)]
    pub durable_completion_priority: bool,
    #[serde(default)]
    pub openraft_async_flush: bool,
    #[serde(default)]
    pub snapshot_interval_entries: u64,
    #[serde(default = "application_checkpoint_bytes")]
    pub application_checkpoint_bytes: u64,
    #[serde(default)]
    pub background_checkpoint: bool,
    #[serde(default)]
    pub staged_raft_snapshot: bool,
    #[serde(default)]
    pub serialize_bulk_preparation: bool,
    #[serde(default)]
    pub trace_durability_spans: bool,
    #[serde(default)]
    pub wal_retirement_budget_bytes: Option<u64>,
    #[serde(default = "wal_reclamation_bytes")]
    pub wal_reclamation_bytes: u64,
}
fn peer_batch_size() -> usize {
    1
}
fn tick_ms() -> u64 {
    20
}
fn capacity() -> usize {
    4096
}
fn batch_size() -> usize {
    64
}
fn max_speculative_proposals() -> usize {
    1
}
fn max_inflight_appends() -> usize {
    DEFAULT_MAX_INFLIGHT_APPENDS
}
fn application_checkpoint_bytes() -> u64 {
    crate::model::DEFAULT_APPLICATION_JOURNAL_CHECKPOINT_BYTES
}
fn wal_reclamation_bytes() -> u64 {
    64 * 1024 * 1024
}
impl Config {
    /// Keep the same client admission budget for all adapters. The message
    /// engines reserve inbox space for replication and application completions.
    pub fn client_capacity(&self) -> usize {
        self.capacity
            .saturating_sub((self.capacity / 4).clamp(1, 64))
            .max(1)
    }

    /// Refuse options that would otherwise be silently ignored by an adapter.
    /// Library-specific controls are not equivalent merely because they share
    /// the same configuration file.
    pub fn validate_adapter(&self, implementation: &str) -> Result<()> {
        if self.max_speculative_proposals != max_speculative_proposals()
            && !self.pipelined_durability
        {
            bail!("max_speculative_proposals requires pipelined durability")
        }
        if self.proposal_batch_wait_us > 200
            || (self.proposal_batch_wait_us > 0
                && (implementation != "rafter" || self.pipelined_durability))
        {
            bail!("proposal batch wait must be at most 200 us and requires synchronous Rafter persistence");
        }
        if let Some(bytes) = self.max_inflight_bytes {
            if implementation != "rafter" || !(APPEND_BYTES..=64 * APPEND_BYTES).contains(&bytes) {
                bail!("explicit inflight byte limit requires Rafter and must be between one and 64 append batches");
            }
        }
        if implementation != "openraft" && self.openraft_async_flush {
            bail!("async OpenRaft flushing requires the OpenRaft adapter")
        }
        if self.serialize_bulk_preparation && !self.staged_raft_snapshot {
            bail!("serialized preparation requires staged Raft and application snapshots");
        }
        if self.trace_durability_spans && (implementation != "rafter" || !self.diagnostics) {
            bail!("durability spans require the Rafter adapter with diagnostics");
        }
        if self.combine_peer_proposals && (!self.ordered_apply || !self.peer_message_stream) {
            bail!(
                "ready peer/proposal combination requires ordered apply and peer message streaming"
            );
        }
        if self.staged_raft_snapshot
            && (!self.background_checkpoint || self.wal_retirement_budget_bytes.is_none())
        {
            bail!("staged Raft snapshots require staged application checkpoints and deferred WAL cleanup");
        }
        if (self.background_checkpoint || self.wal_retirement_budget_bytes.is_some())
            && (implementation != "rafter" || self.snapshot_interval_entries == 0)
        {
            bail!("background maintenance requires Rafter with snapshots");
        }
        if implementation != "rafter"
            && (self.application_checkpoint_bytes != application_checkpoint_bytes()
                || self.wal_reclamation_bytes != wal_reclamation_bytes())
        {
            bail!("application checkpoint and WAL reclamation byte controls require the Rafter adapter")
        }
        if implementation != "rafter"
            && (self.pipelined_durability
                || self.combine_peer_proposals
                || self.durable_completion_priority
                || self.peer_batch_size != 1
                || self.snapshot_interval_entries != 0)
        {
            bail!(
                "pipeline scheduling, peer group commit, and snapshots require the Rafter adapter"
            )
        }
        match implementation {
            "rafter" | "raft-rs" => {}
            "openraft" => {
                if self.ordered_apply || self.peer_message_stream {
                    bail!("OpenRaft uses its native application callbacks and request/reply peer RPCs")
                }
                if self.max_inflight_appends != DEFAULT_MAX_INFLIGHT_APPENDS {
                    bail!("OpenRaft has no equivalent max_inflight_appends control")
                }
            }
            _ => bail!("unknown benchmark adapter: {implementation}"),
        }
        Ok(())
    }

    pub fn rafter_inflight_bytes(&self) -> usize {
        self.max_inflight_bytes
            .unwrap_or(self.max_inflight_appends * APPEND_BYTES)
    }

    /// Effective benchmark controls, retained in node status/evidence. Null
    /// means the library does not expose the corresponding control, not zero.
    pub fn adapter_settings(&self, implementation: &str) -> serde_json::Value {
        let message_engine = implementation != "openraft";
        serde_json::json!({
            "schema": 1,
            "client_capacity": self.client_capacity(),
            "client_timeout_ms": CLIENT_TIMEOUT_MS,
            "tokio_workers": 4,
            "heartbeat_ms": HEARTBEAT_TICKS * self.tick_ms,
            "election_timeout_ms": [ELECTION_TICKS * self.tick_ms, 2 * ELECTION_TICKS * self.tick_ms],
            "election_timeout_upper_inclusive": implementation == "rafter",
            "election_clock": if message_engine { "logical ticks" } else { "wall clock" },
            "election_tick_ms": message_engine.then_some(self.tick_ms),
            "election_policy": if implementation == "rafter" {
                "base plus deterministic node/term/campaign jitter"
            } else { "native randomized timeout" },
            "proposal_batch_entries": message_engine.then_some(self.batch_size),
            "proposal_batch_wait_us": (implementation == "rafter").then_some(self.proposal_batch_wait_us),
            "staged_raft_snapshot": (implementation == "rafter").then_some(self.staged_raft_snapshot),
            "serialize_bulk_preparation": (implementation == "rafter").then_some(self.serialize_bulk_preparation),
            "combine_peer_proposals": (implementation == "rafter").then_some(self.combine_peer_proposals),
            "append_batch_bytes": message_engine.then_some(APPEND_BYTES),
            "append_batch_entries": (!message_engine).then_some(self.batch_size),
            "max_inflight_appends": message_engine.then_some(self.max_inflight_appends),
            "max_inflight_bytes": (implementation == "rafter")
                .then_some(self.rafter_inflight_bytes()),
            "application_driver": if !message_engine { "OpenRaft state-machine callback" }
                else if self.ordered_apply { "bench-common/ApplicationWorker" }
                else { "inline shared durable application" },
            "peer_transport": if self.peer_message_stream { "message stream" }
                else { "request/reply" },
            "peer_codec": match implementation {
                "rafter" => "rafter-codec",
                "raft-rs" => "protobuf",
                _ => "serde_json",
            },
        })
    }

    pub fn load() -> Result<Self> {
        let args: Vec<_> = std::env::args().collect();
        if args.len() != 3 || args[1] != "--config" {
            bail!("usage: {} --config node.json", args[0]);
        }
        let c: Self = serde_json::from_slice(&fs::read(&args[2])?)?;
        if c.id == 0
            || c.cluster.is_empty()
            || !c.peers.contains_key(&c.id)
            || c.peers.keys().copied().collect::<Vec<_>>() != vec![1, 2, 3]
            || c.tick_ms != 20
            || c.capacity == 0
            || (c.ordered_apply && c.capacity < 2)
            || c.capacity > 65536
            || c.batch_size == 0
            || c.batch_size > 64
            || c.peer_batch_size == 0
            || c.peer_batch_size > 64
            || c.max_speculative_proposals == 0
            || c.max_speculative_proposals > 64
            || c.max_inflight_appends == 0
            || c.max_inflight_appends > 64
            || (c.durable_completion_priority && !c.pipelined_durability)
            || (c.durable_completion_priority && c.combine_peer_proposals)
            || (c.snapshot_interval_entries > 0 && (!c.ordered_apply || !c.peer_message_stream))
            || c.snapshot_interval_entries > 1_000_000_000
            || c.application_checkpoint_bytes == 0
            || c.application_checkpoint_bytes > 1024 * 1024 * 1024
            || c.wal_retirement_budget_bytes
                .is_some_and(|budget| budget <= c.wal_reclamation_bytes)
            || c.wal_reclamation_bytes == 0
            || c.wal_reclamation_bytes > 1024 * 1024 * 1024
        {
            bail!("v1 requires voters 1,2,3, 20 ms ticks, capacity <= 65536, batch and inflight limits in 1..64, application checkpoint and WAL reclamation bytes in 1..1073741824, compatible scheduling options and one mixed-input policy, and ordered application and the peer message stream for snapshot compaction");
        }
        if c.peers.get(&c.id) != Some(&c.peer) {
            bail!("own peer address does not match peers map");
        }
        Ok(c)
    }
    /// Lock the node directory across process lifetimes. A killed process releases the OS lock.
    /// The identity marker rejects accidental reuse for another node, implementation or voter set.
    pub fn lock_directory(&self, implementation: &str) -> Result<File> {
        fs::create_dir_all(&self.data_dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.data_dir.join("LOCK"))?;
        lock.try_lock_exclusive()
            .context("node directory is already in use")?;
        let identity = serde_json::json!({"schema":1,"node":self.id,"cluster":self.cluster,
            "implementation":implementation,"voters":self.peers});
        let path = self.data_dir.join("IDENTITY.json");
        if path.exists() {
            let old: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
            if old != identity {
                bail!("data-directory identity mismatch");
            }
        } else {
            use std::io::Write;
            let mut f = OpenOptions::new().create_new(true).write(true).open(path)?;
            f.write_all(&serde_json::to_vec(&identity)?)?;
            f.sync_all()?;
            File::open(&self.data_dir)?.sync_all()?;
            if let Some(parent) = self.data_dir.parent() {
                File::open(parent)?.sync_all()?;
            }
        }
        Ok(lock)
    }
}

#[cfg(test)]
mod config_tests;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Request {
    pub op: String,
    #[serde(default)]
    pub command: Option<model::Command>,
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Reply {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<model::Outcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leader_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info: Option<serde_json::Value>,
}
impl Reply {
    pub fn status(s: &str) -> Self {
        Self {
            status: s.into(),
            ..Self::default()
        }
    }
    pub fn error(s: impl ToString) -> Self {
        Self {
            status: "error".into(),
            detail: Some(s.to_string()),
            ..Self::default()
        }
    }
    pub fn applied(result: model::Outcome) -> Self {
        Self {
            status: "ok".into(),
            result: Some(result),
            ..Self::default()
        }
    }
}
