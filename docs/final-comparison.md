# Final fixed-profile Raft comparison

This run closes the current performance-tuning cycle. It changes benchmark
orchestration and reporting only; it does not change any Raft implementation,
storage algorithm, or tuning setting.

## Exact starting point

Prepare the benchmark branch from
`d795f875dbf12fa0eb6a92f269f98998fe977e18`. Keep its
`implementations.lock.json`, `Cargo.lock`, and `microbench/Cargo.lock`
unchanged. The Rafter runtime/storage revision is
`6c97261777dd43c86693149aee466c7d44089534`; the kernel remains
`e6aa7588d1c2570b13a7a555ca9e86292d2909d0`.
The comparison pins are raft-rs 0.7.0 and OpenRaft 0.9.24.

## Predeclared matrix

| Section | Configurations | Workloads | Repetitions |
|---|---|---|---|
| In memory | Rafter, raft-rs, OpenRaft | Existing common serial, burst/drain, and large-payload workloads | 9 cyclically ordered repetitions |
| Retained-log durable writes | Rafter WAL, raft-rs, OpenRaft synchronous, OpenRaft asynchronous | 100, 1,000, 3,000, 4,000, 8,000 offered writes/s, and saturation | 4 cyclically ordered repetitions |
| Rafter maintenance appendix | Rafter WAL with published-snapshot reuse | 3,000 and 4,000 offered writes/s | 3 |
| Separate low-load diagnostics | The same four durable configurations | 1,000 offered writes/s | 1 |

The durable plan has 106 cases: 96 retained-log timing cases, six maintenance
timing cases, and four diagnostic cases. Fixed-rate timing windows are 32 seconds
after six seconds of warmup. Saturation windows are 60 seconds after ten seconds
of warmup. Diagnostic windows are 45 seconds after eight seconds of warmup.
The complete durable plan declares 4,600 load-window seconds (76 minutes,
40 seconds), excluding builds, finite history checks, process startup, recovery,
and the in-memory suite. The workflow permits 180 minutes.

All cases run sequentially on one hosted Linux runner. Durable cases use the
same selected volume, fresh case directories, three processes over TCP, 512-byte
values, 10,000 keys, 64 client workers, and 64 pending slots.
Exact runtime settings, builds, hardware, storage topology, host pressure,
measurements, histories, restart checks, and hashes remain in the evidence.
Host profiles are recorded before and after the suite; stressed observations
are retained without discarding unfavorable cases.

## Frozen Rafter configuration

Build WAL storage with peer-group commit, ordered apply, and the opt-in
`reuse-published-snapshot` feature. Use the same binary in both durable sections.
Ready-work combination is enabled, the peer-message cap is four, the per-follower
window is eight batches and 4 MiB, batching wait is zero, and message streaming is
enabled. Staged Raft snapshots and preparation serialization remain disabled.

The competitor comparison disables snapshots for every configuration.
Snapshot-reference reuse is selected but unexercised in that section.
Maintenance is reported separately because equivalent competitor maintenance
adapters are not implemented.

| Maintenance rate | Snapshot interval | App checkpoint / WAL reclamation thresholds |
|---|---:|---:|
| 3,000/s | 34,000 entries | 24 MiB |
| 4,000/s | 45,500 entries | 32 MiB |

Both maintenance rates use deferred WAL retirement with a 512 MiB retirement
budget, staged application checkpoints, synchronous Raft snapshot publication,
and durable snapshot-reference reuse. The runner verifies actual maintenance
activity rather than treating an enabled option as proof it ran.

## Interpretation

Fixed-rate service qualification requires all repetitions to achieve at least
99% of offered load, p99 at most 20 ms, p99.9 at most 50 ms, and zero unsent
arrivals, errors, and unknown outcomes, with passing evidence checks.
Missing or failed repetitions cannot qualify a rate.

Saturation is reported as closed-loop throughput and latency and never enters
fixed-rate capacity qualification. Diagnostics never enter timing medians.
The maintenance appendix never enters the retained-log competitor ranking.
Evidence/recovery failures and service-objective failures have separate verdicts.
The run retains all predeclared cases even when a service objective fails.

These are comparisons of the pinned libraries and their integrations. Codecs,
storage representations, and application scheduling differ. This is not a
multi-host, TLS, dynamic-membership, or production-capacity qualification.
The in-memory burst/drain workload is not the retired Rafter durable pipeline API.

## Run and inspect

Run the focused plan/report tests and inspect the matrix before publishing:

```sh
python3 -m unittest discover -s tests -p 'test_final_comparison.py'
python3 -m benchctl.final_comparison --plan-only
```

The dedicated workflow runs when its file is pushed to
`perf/final-comparison-20261210`. Its permissions are read-only and it changes no
repository settings. It also has a manual workflow-dispatch trigger.
The ordinary `baseline.yml` remains unchanged.

For an already prepared local checkout with the required Rust/Go tools:

```sh
./raft-bench microbench --mode full --runs 9 --output results/final-memory
./raft-bench verify results/final-memory
python3 -m benchctl.final_comparison \
  --output results/final-comparison \
  --data-root /path/to/benchmark-volume/final-comparison-data
```

Download `final-raft-comparison-<run-id>` after the workflow completes and open
`results/index.html`. The artifact contains the full reports and raw evidence.
`results/summary.md` is the concise durable summary.

No measured result is included in this preparation package.
