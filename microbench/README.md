# In-memory benchmarks

```sh
./raft-bench microbench --runs 9
./raft-bench microbench --mode rafter-only --rafter-ref <branch-or-SHA>
```

`full` compares serial, pipelined, and large-payload workloads across all three
engines. Nine repetitions form three complete execution-order rotations.
`rafter-only` adds read, codec, service, and MultiRaft probes; use eight runs
for two complete rotations of its four binaries.

The three-engine comparison uses the versioned
`three-voter-application-drain-v2` contract. Per-proposal latency ends when the
reference application operation completes on the leader. Burst throughput also
includes an explicit commit-propagation heartbeat and waiting for application
on all three voters before the next burst.
Payload sizes, operation counts, and burst depths are shared and checked across
engines. The report rejects a process output attributed to the wrong library or
a different workload/completion contract. Original reports retain their earlier
contract and must not be pooled with new timings.

The Rust benchmark sources are maintained here; Rafter itself is a pinned Git
dependency. [UPSTREAM.json](UPSTREAM.json) records the original source revision
and blobs. Raw version strings come from the imported harness; the enclosing
report records the actual selected Rafter commit.
