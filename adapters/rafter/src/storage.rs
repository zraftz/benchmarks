//! Explicit backend selection; every mode retains synchronous durable receipts.
use rafter_runtime::DurableRaftNode;
#[cfg(feature = "wal-hard-state")]
pub use rafter_storage::durable_batch::WalRaftNodeStores as NodeStores;
#[cfg(feature = "wal-hard-state")]
use rafter_storage::durable_batch::{WalRaftHardStateStore as HardState, WalRaftLogSegment as Log};
#[cfg(not(feature = "wal-hard-state"))]
use rafter_storage::FileRaftHardStateStore as HardState;
#[cfg(not(feature = "wal-hard-state"))]
use rafter_storage::FileRaftLogSegment as Log;
#[cfg(not(feature = "wal-hard-state"))]
pub use rafter_storage::FileRaftNodeStores as NodeStores;
use rafter_storage::FileRaftSnapshotStore;
use std::path::Path;

pub const HARD_STATE_BACKEND: &str = if cfg!(feature = "wal-hard-state") {
    "wal"
} else {
    "replace"
};
pub type Node = DurableRaftNode<HardState, Log, FileRaftSnapshotStore>;

pub fn open(
    directory: &Path,
    wal_reclamation_bytes: u64,
    retirement_budget: Option<u64>,
) -> anyhow::Result<NodeStores> {
    #[cfg(feature = "wal-hard-state")]
    {
        use rafter_storage::durable_batch::WalRaftNodeStoresOptions;
        use std::{io, num::NonZeroU64};

        let threshold = NonZeroU64::new(wal_reclamation_bytes)
            .ok_or_else(|| io::Error::other("WAL reclamation threshold must be nonzero"))?;
        let mut options =
            WalRaftNodeStoresOptions::new().with_reclamation_threshold_bytes(threshold);
        if let Some(bytes) = retirement_budget {
            let budget = NonZeroU64::new(bytes)
                .ok_or_else(|| io::Error::other("WAL retirement budget must be nonzero"))?;
            options = options.with_background_retirement(budget);
        }
        Ok(NodeStores::open_with_options(directory, options)?)
    }
    #[cfg(not(feature = "wal-hard-state"))]
    {
        let _ = wal_reclamation_bytes;
        if retirement_budget.is_some() {
            anyhow::bail!("background WAL retirement requires the WAL backend");
        }
        Ok(NodeStores::open(directory)?)
    }
}

pub fn retirement_status(node: &Node) -> serde_json::Value {
    #[cfg(feature = "wal-hard-state")]
    if let Some(status) = node.log_store().retirement_status() {
        return serde_json::json!({
            "pending_bytes": status.pending_bytes,
            "oldest_pending_ns": status.oldest_pending.as_nanos(),
            "completed": status.completed,
            "failures": status.failures,
        });
    }
    let _ = node;
    serde_json::Value::Null
}
