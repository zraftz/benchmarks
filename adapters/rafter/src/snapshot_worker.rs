//! One local preparation at a time, with preparation telemetry transferred to the owner.

use anyhow::Result;
use bench_common::diagnostics::{BulkPreparation, Diagnostics};
use rafter::RetiredLogEntries;
use rafter_storage::{
    telemetry::{self, Metric},
    PreparedSnapshotFile, RaftSnapshotStoreWriteError, SnapshotFilePreparation,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::Poll,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const DATA_STAGES: [&str; 2] = ["snapshot_data_write", "snapshot_data_sync"];

#[derive(Default)]
pub struct Worker {
    job: Option<JoinHandle<Finished>>,
    retry_at: Option<Instant>,
    started: u64,
    published: u64,
    stale: u64,
    preparation_failures: u64,
    timings: BTreeMap<&'static str, Metric>,
}

pub struct Publication {
    pub index: u64,
    pub bytes: u64,
    pub retired: RetiredLogEntries,
}

struct Finished {
    prepared: Result<PreparedSnapshotFile, RaftSnapshotStoreWriteError>,
    ready_at: Option<Instant>,
    encode_elapsed: Option<u64>,
    timings: BTreeMap<&'static str, Metric>,
}

struct Activity(Arc<AtomicBool>);

impl Activity {
    fn start(active: Arc<AtomicBool>) -> Self {
        active.store(true, Ordering::Release);
        Self(active)
    }
}

impl Drop for Activity {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Worker {
    pub fn start(
        &mut self,
        reservation: SnapshotFilePreparation,
        payload: Arc<Vec<u8>>,
        encode_elapsed: Option<u64>,
        diagnostics: &Diagnostics,
    ) -> Result<()> {
        if self.job.is_some() {
            anyhow::bail!("Raft snapshot preparation already in flight");
        }
        let diagnostics = diagnostics.clone();
        let queued = diagnostics.start();
        if diagnostics.enabled() {
            telemetry::track_snapshot_preparation(diagnostics.raft_snapshot_activity());
        }
        self.job = Some(
            thread::Builder::new()
                .name("benchmark-raft-snapshot".into())
                .spawn(move || {
                    diagnostics.elapsed("raft_snapshot_preparation_queue_ns", queued);
                    telemetry::set_enabled(diagnostics.enabled());
                    let prepared = diagnostics.prepare_bulk(BulkPreparation::Raft, || {
                        let _activity = diagnostics
                            .enabled()
                            .then(|| Activity::start(diagnostics.raft_snapshot_activity()));
                        reservation.prepare(&payload)
                    });
                    drop(payload);
                    let ready_at = diagnostics.start();
                    let timings = if diagnostics.enabled() {
                        telemetry::snapshot()
                            .into_iter()
                            .filter(|(name, _)| DATA_STAGES.contains(name))
                            .collect()
                    } else {
                        BTreeMap::new()
                    };
                    Finished {
                        prepared,
                        ready_at,
                        encode_elapsed,
                        timings,
                    }
                })?,
        );
        self.started += 1;
        Ok(())
    }

    pub fn poll(
        &mut self,
        node: &mut crate::storage::Node,
        diagnostics: &Diagnostics,
    ) -> Result<Poll<Option<Publication>>> {
        let Some(job) = &self.job else {
            return Ok(
                if self
                    .retry_at
                    .is_some_and(|retry_at| Instant::now() < retry_at)
                {
                    Poll::Pending
                } else {
                    Poll::Ready(None)
                },
            );
        };
        if !job.is_finished() {
            return Ok(Poll::Pending);
        }
        let finished = self
            .job
            .take()
            .unwrap()
            .join()
            .map_err(|_| anyhow::anyhow!("Raft snapshot preparation panicked"))?;
        for (name, timing) in finished.timings {
            if timing.calls != 0 {
                let metric = match name {
                    "snapshot_data_write" => "raft_snapshot_background_write_ns",
                    _ => "raft_snapshot_background_sync_ns",
                };
                diagnostics.observe(metric, timing.total_ns);
                add_metric(self.timings.entry(name).or_default(), &timing);
            }
        }
        let prepared = match finished.prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                self.preparation_failures += 1;
                self.retry_at = Some(Instant::now() + Duration::from_secs(1));
                eprintln!("Raft snapshot preparation failed: {error}");
                return Ok(Poll::Pending);
            }
        };
        let index = prepared.descriptor().metadata.last_included_index.0;
        let bytes = prepared.descriptor().application_payload_len;
        diagnostics.elapsed("raft_snapshot_ready_to_publish_ns", finished.ready_at);
        let publication = diagnostics.start();
        let trace = diagnostics.durability_trace();
        let span = trace.start();
        let retired = node.compact_log_with_prepared_snapshot_file(prepared)?;
        if let Some((at, clock)) = span {
            trace.report("raft_snapshot_publish_and_compact", at, clock.elapsed());
        }
        diagnostics.elapsed("raft_snapshot_publish_and_compact_ns", publication);
        let Some(retired) = retired else {
            self.stale += 1;
            return Ok(Poll::Ready(None));
        };
        self.published += 1;
        if let Some(elapsed) = finished.encode_elapsed {
            diagnostics.observe("application_snapshot_encode_ns", elapsed);
        }
        Ok(Poll::Ready(Some(Publication {
            index,
            bytes,
            retired,
        })))
    }

    /// Keep the existing native stage receipt complete, with separate worker timings
    /// exported by Diagnostics. The two transferred stages only run on the worker.
    #[cfg(feature = "peer-group-commit")]
    pub fn include_preparation_metrics(&self, native: &mut [(&str, Metric)]) {
        for (name, metric) in native {
            if let Some(timing) = self.timings.get(name) {
                add_metric(metric, timing);
            }
        }
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({
            "started": self.started,
            "published": self.published,
            "stale": self.stale,
            "preparation_failures": self.preparation_failures,
            "in_flight": self.job.is_some(),
        })
    }
}

fn add_metric(total: &mut Metric, added: &Metric) {
    total.calls = total.calls.saturating_add(added.calls);
    total.total_ns = total.total_ns.saturating_add(added.total_ns);
    total.max_ns = total.max_ns.max(added.max_ns);
    total
        .buckets
        .resize(total.buckets.len().max(added.buckets.len()), 0);
    for (target, count) in total.buckets.iter_mut().zip(&added.buckets) {
        *target = target.saturating_add(*count);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            let _ = job.join();
        }
    }
}
