# Raft benchmarks

Historical qualified durable-service evidence: [one-minute summary](reports/qualified-35386922113/summary.md) ·
[static HTML](reports/qualified-35386922113/report.html) ·
[normalized JSON](reports/qualified-35386922113/summary.json)

That report retains benchmark source `ff5c1253dcae6734b080731ddbea41c7e8818cdd`
and Rafter `88d43848e460187cfb80a15a28c3ef855b20595b` exactly as measured.
Benchmark commit `8ee6e2c1f6f396f9b1212ba7aae8a0f7a0a3bad7` has the same Git tree as
the recorded benchmark source; the archived report does not relabel the run.

Historical qualified in-memory evidence: [summary](reports/qualified-in-memory-34654362991/summary.md) ·
[HTML](reports/qualified-in-memory-34654362991/report.html) ·
[JSON](reports/qualified-in-memory-34654362991/summary.json)

Compare Rafter, raft-rs, and OpenRaft with two suites:

| Suite | Measures | Output |
|---|---|---|
| **In memory** | Serial, pipelined, and large-payload replication in one process | HTML comparison, JSON, raw repetitions |
| **Durable service** | Three processes over TCP, synced storage, client load, and restart checks | HTML comparison, measurements, logs, checksums |

## Fair comparisons

The default comparison runs **all three engines with the same workload and
success contract**. In memory, every replica executes the same reference
application operation. Each submission burst requests commit propagation and
drains application work on all three voters before the next burst; per-operation latency still ends at leader
application. In the durable suite, success requires both Raft commitment and a
synced application journal, using the same client protocol, load generator,
retry identities, payload, concurrency, warmup, and recovery checks.

Shared durable defaults are three voters, four Tokio workers per process, a
100 ms heartbeat, a 1–2 second election range, a 4,032-operation client
admission budget, and a 10-second adapter deadline. Rafter and raft-rs both
honor the configured append window
(eight by default) and use a 512 KiB append byte budget. OpenRaft exposes an
entry-count cap instead; its unavailable byte/window controls are recorded as
`null`, never presented as equivalent settings. Every node reports its actual
`adapter_settings` in the retained status evidence.

These are comparisons of the libraries **and their integrations**. Native
storage, codecs, election policies, and scheduling still differ. See the
[adapter matrix and limitations](docs/methodology.md#adapter-parity-and-remaining-differences)
before interpreting a lead. Unsupported options fail instead of being silently
ignored. Reports reject mismatched workload/completion definitions, and current
in-memory evidence has a versioned contract so it cannot be pooled with the
older burst timing.

Use complete engine rotations: nine repetitions for the three-engine in-memory
suite and three (or a multiple of three) for the durable baseline. Short smoke
runs qualify behavior, not a performance ranking. Keep the competing versions
and workload fixed while testing a Rafter change, and rerun every engine on the
same host.

## Current zraftz stack

Both Cargo workspaces use exact Git revisions from the split `zraftz`
repositories. The checked-in component graph matches
[Rafter Qualification's component manifest at `9c2f9800f512`](https://github.com/zraftz/rafter-qualification/blob/9c2f9800f5124fef5ec9145c2518e4c6d8cb7d42/components.json):

| Component | Pinned revision |
|---|---|
| `zraftz/rafter` | `e6aa7588d1c25` |
| `zraftz/rafter-runtime` | `21c1e85e47a8` |
| `zraftz/rafter-app` | `8025da8dddef` |
| `zraftz/rafter-transport` | `242441e4caf3` |
| `zraftz/rafter-multiraft` | `0d2e576f790c` |

Full hashes and the comparison pins (`raft` 0.7.0 and `openraft` 0.9.24) live in
[`implementations.lock.json`](implementations.lock.json). Newer component heads
must form one compatible graph before replacing these pins. A moved repository
or an updated library does not relabel historical measurements. Original import
URLs in `microbench/UPSTREAM.json` and archived reports remain provenance.

## Run on GitHub

Open **Actions → Baseline benchmark → Run workflow**. Leave `rafter_ref`
blank to use the checked-in split component pins in
[`implementations.lock.json`](implementations.lock.json). Supply a tracked
component JSON file in the format used by Rafter Qualification's
`components.json` to benchmark a different compatible stack. Both Cargo
workspaces validate and retain the exact graph.

```sh
gh workflow run baseline.yml --repo zraftz/benchmarks -f suite=both
```

For your own runner, choose `self-hosted` for Linux or `self-hosted-macos`
for macOS. The machine needs access to this repo and the matching GitHub labels
(`self-hosted` plus `linux` or `macOS`). Use `suite=runner-check` to see the
machine, tool availability, and temporary volume before running a benchmark.

Install Git, `rustup`, `protoc`, and a C/C++ toolchain on the runner. On macOS,
put Python 3.11 or later on the runner service's PATH too. Durable data uses the
runner's temporary directory. Nonzero loopback delay needs Linux, `tc`, `ping`,
and noninteractive sudo for `tc`. The kernel stall diagnostic also needs Linux.

Download the `benchmarks-<run-id>` artifact. Open `results/microbench/report.html`
and/or `results/baseline/report.html`. Raw measurements and source/build identity
are alongside each report. Shared GitHub runners provide an initial reference;
rerun all engines together when comparing changes.

The baseline workflow's **reclamation** suite runs the predeclared same-code
service comparison on the selected runner. It binds the suite to the workflow SHA
and one exact Rafter SHA, and retains the report even when an objective fails:

```sh
gh workflow run baseline.yml --repo zraftz/benchmarks \
  -f suite=reclamation
```

For `reclamation`, `rafter_ref` must be blank or an exact kernel SHA; a full
component manifest is supported by the ordinary and paired comparison paths.
The workflow reports observational results with per-case pressure receipts.
Use `./raft-bench reclamation-load` for fixed-machine qualification.

Selected runs also produce `results/summary/`:

| File | Use |
|---|---|
| `report.html` | One-page implementation-performance report |
| `summary.md` | GitHub summary, PR, or README excerpt |
| `summary.json` | Normalized metrics and exact source-case references |

The page asks four questions: consensus in memory, durable replication,
complete durable service, and failure/sustained operation. Missing or
incompatible evidence stays visibly unmeasured. The generator is deterministic
and does not use an LLM or require an API key.

The durable baseline runs 27 cases: three engines × three load levels × three
repetitions, with 60 seconds measured per case. Allow about 40–60 minutes.
`rafter-only` runs the extra in-memory read, codec, service, and MultiRaft probes.

## Run locally

Needs Rust 1.88.0, Python 3.11+, Go 1.22+, Git, `protoc`, and a C compiler.
Linux is recommended. Data storage must support file and directory syncs.
Verify the exact compiler and tool prerequisites before investing in a long run:

```sh
./raft-bench doctor
```

The doctor makes no installations and exits unsuccessfully when the pinned
Rust/Cargo version, minimum Python/Go versions, or required unversioned tools
are unavailable.

Before using a new fixed machine for evidence, characterize the exact data
volume while the host is idle:

```sh
./raft-bench machine-profile \
  --data-root /path/to/benchmark-disk \
  --output results/machine-profile
```

The predeclared 15-second objective requires at least 20 GiB available and
bounds idle CPU use, iowait, steal, cgroup throttling, CPU/I/O/memory pressure,
and any exposed hardware-throttle counter. The receipt records CPU frequency
policy, clock, NUMA, filesystem, and block topology, then measures 16 complete
write/sync/rename/directory-sync/delete cycles on the selected volume. Storage
latencies are diagnostic, not a gate. Missing required Linux counters do not
pass; unavailable hardware-throttle counters remain explicit but optional.
`--record-only` retains an incomplete or stressed-host observation without
relabeling it as qualified.

```sh
./raft-bench microbench --runs 9

./raft-bench build
./raft-bench run --rates 0,100,1000 --runs 3 --data-root /path/to/benchmark-disk
```

`--rafter-ref` is also accepted by `microbench`. Selection updates both local
manifests and lockfiles; omitted refs use the current selection. Use
`./raft-bench select-rafter components.json` to select once before running both suites.
Rafter source is fetched as a dependency; its checkout is never edited.
Paired suites archive both builds, run their functional smokes, then restore the
tracked dependency selection and invalidate the working build receipt. This
leaves the exact benchmark checkout clean for the next fixed-machine suite.
When both arms select the same exact revision and compile-time features, the
runner tests and builds it once, then archives that identical verified binary
and receipt for both runtime configurations.
Pipeline experiments may vary the bounded per-follower replication window with
`--max-inflight-appends`; the default remains Rafter's eight append batches.
Run the finite WAL snapshot and reclamation smoke directly:

```sh
./raft-bench build --rafter-hard-state wal --peer-group-commit --ordered-apply
./raft-bench run --smoke --implementations rafter --rates 0 \
  --ordered-apply --peer-message-stream --peer-batch-size 32 \
  --snapshot-interval-entries 8 --scenario snapshot-catchup \
  --application-checkpoint-bytes 1
```

That scenario kills a follower before load, requires a newer leader snapshot,
then proves snapshot installation and acknowledged canaries after restart. It
does not qualify reclamation latency. After the matching Raft snapshot and WAL
compaction are durable, snapshot-enabled Rafter checkpoints the benchmark
application journal to that applied boundary when its physical history exceeds
64 MiB per node. Smaller durable journals remain append-only until the bound is
crossed. Default cases that do not enable snapshots remain append-only.

On a fixed machine, qualify the service cost and physical effect of reclamation
without editing the suite after observing results:

```sh
./raft-bench reclamation-load \
  --rafter-sha <exact-40-character-sha> \
  --benchmark-sha <exact-benchmark-commit> \
  --data-root /path/to/benchmark-disk \
  --output results/reclamation-load-<sha>
```

This is a same-binary Rafter comparison: reclamation disabled versus checkpoint
intervals of 10,000 and 100,000 applied entries, at 3,000 writes/s and
saturation. Three repetitions rotate the three arms through every execution
position. The default is 24 cases and 28 declared warmup/measurement minutes,
excluding qualification and process overhead. The command first requires a
fresh fixed-machine profile, then emits `reclamation-under-load.json` and a
concise Markdown report. It fails unless
every snapshot arm compacts during every measured interval, preserves complete
request accounting, stays within the predeclared throughput/tail budgets, and
uses fewer allocated managed Raft bytes than its same-seed no-snapshot control
both after load and after the mandatory restart. Managed Raft bytes include WAL
and snapshot data and metadata. After final restart, the receipt must also show
exactly one selected snapshot envelope and manifest for each node with a
positive durable snapshot index, none before that node's staggered first
snapshot boundary, and no temporary snapshot artifacts. These values are
checkpoint intervals, not retained-suffix sizes.

Every current Rafter WAL case records controller-observed logical and allocated
bytes before measurement, after measurement, and after final restart. Raft WAL,
its manifest, Raft snapshot envelopes, manifests and temporary artifacts, and
the application journal are reported separately. Reclamation runs compare the
checkpointed application journal with the append-only no-snapshot control and
require one authoritative journal with no checkpoint temporary after restart.
Temporary bytes remain part of the managed Raft total but do not count as
retained snapshot generations. The live node files are removed after
verification, so the sealed receipt is a controller `stat` observation rather
than a retained copy of the database.

Results live under `results/`. Verify a case or an in-memory suite with:

```sh
./raft-bench verify <result-directory>
```

Generate or regenerate a layered report from immutable evidence with:

```sh
./raft-bench summary \
  --durable-suite /path/to/results/paired \
  --storage-suite /path/to/hard-state-evidence \
  --wal-reclamation-suite /path/to/wal-reclamation-evidence \
  --history-suite /path/to/prior/results/paired \
  --output /path/to/new-report
```

The WAL reclamation importer expects the exact 512-, 10,000-, and 100,000-entry
retained-suffix component receipts plus their independently hashed summaries.
The 512-entry shape retires 102,400 entries per round. The importer replays
physical-file, accounting, phase, and reopen invariants. The report labels
runner timings as diagnostics and does not promote this component check into
complete-service or competitor performance evidence.

When a paired suite contains several candidate batch caps, pass
`--headline-variant candidate-b32` (or another explicit variant). The report
never selects the most attractive candidate automatically. Paired runs may
retain both `openraft` and `openraft-async`; pass `--headline-control-variant`
to choose one explicitly. With more than one control, no headline is selected
implicitly. The baseline workflow exposes the same choices as
`headline_rafter_variant` and `headline_openraft_control`, so a multi-variant
run can publish a predeclared headline without choosing after seeing results.

The archived pipeline and journal results describe the original source and
builds. The current split stack measures synchronous durable stepping with
replace or WAL hard state; archived pipeline results are not evidence for those
new builds. Run `scripts/storage-checks EVIDENCE_DIRECTORY` to
check publication, reopen, and fixed-suffix WAL reclamation on the current pins.

## Compare changes

In paired CI, give prior and candidate split component pins, choose each embedding mode, and keep batch caps
fixed to isolate a change. Runs alternate both revisions with OpenRaft on one
runner. Timing and diagnostic cases stay separate in `results/paired/`.

| Option | Purpose |
|---|---|
| Build `--peer-group-commit`, run `--peer-batch-size 32` | Drain ready peer events into one durable batch |
| Build/run `--ordered-apply` | Persist application work through the benchmark's bounded ordered worker |
| Run `--peer-message-stream --implementations rafter,raft-rs` | Send peer messages without empty transport replies |
| Build `--rafter-hard-state wal` | Select supported native storage; `replace` is the default |
| Run `--openraft-async-flush --implementations openraft` | Exercise OpenRaft's callback-driven ordered log flusher |

Paired CI offers `inline`, `worker`, and `messages` independently for each
revision. Message modes run with zero and 2 ms added loopback egress delay unless
`network_delays_ms` explicitly selects a smaller or different delay set.

Set `prior_rafter_ref` to enable paired CI. Choose `prior_hard_state` and
`rafter_hard_state` independently. Use the same backend to isolate an embedding change.
Each run uses fresh directories; the WAL has no implicit format migration.
Build receipts and node stats record the choices. Use `--diagnostics` separately for stage counters,
empty-append reasons, and bounded sampled operation timelines; timing runs leave them disabled.
Each timeline names the adapter's first observable Raft commit callback and the later application
dispatch, start, durable completion, and client completion points. These are callback timestamps,
not kernel storage-commit timestamps. Diagnostics also retain owner persistence blocking,
replication-ack queue delay, proposal-batch distribution, and owner-observed full replication-window
time. Per-process samples retain host CPU, cgroup throttling, load, and Linux pressure counters when
available. Each new case derives and seals a measured-load summary from those raw samples;
verification replays both its sampling coverage and counter deltas. The layered report surfaces the
worst observed host signals without using them to remove, accept, or rank a result. Paired CI can restrict timing and diagnostic rates independently.
It can also retain synchronous and asynchronous OpenRaft storage controls as
separately named arms.

Current load-generator receipts retain raw fixed-memory histograms for scheduled
dispatch lateness and worker-start waiting. Verification replays their counts,
bucket-constrained maxima, and published summaries. The capacity table shows
dispatch p99 separately from worker-start and execution latency, so delayed load
generation is not guessed from unsent requests.

### Historical pipeline experiments

The current split runtime uses synchronous durable stepping. The old
`capacity`, `pipeline-thresholds`, speculative-proposal, combined-ACK/proposal,
and completion-priority experiments depended on the retired pipeline API.
They are not supported by the selected stack. Their report readers remain so
archived evidence can be inspected with its original identities and semantics.
The current WAL snapshot/reclamation suite uses the supported `messages` mode.

For a current offered-load comparison, run the three-engine durable suite with
an explicit rate curve, for example `--rates 100,1000,3000,6000,0 --runs 3`.
Keep diagnostic runs separate with `--diagnostics`. Choose settings before
measuring, and inspect errors, unknown outcomes, unsent requests, and tail
latencies alongside throughput.

## Development

```sh
./scripts/check
./raft-bench build
./scripts/smoke
```

[Methodology](docs/methodology.md) · [Contributing](CONTRIBUTING.md) ·
[Manual multi-host setup](deploy/README.md)

Maintained by the Rafter author. Results describe these service integrations;
they are not upstream endorsements. Apache-2.0; see [NOTICE](NOTICE).
