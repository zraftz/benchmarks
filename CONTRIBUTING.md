# Contributing

Run `./scripts/check`, `./raft-bench build`, and `./scripts/smoke` before pushing.
CI runs the development checks, real-cluster smoke tests, and both in-memory
modes. Longer runs use the manual **Baseline benchmark** workflow.

Keep both Cargo.lock files checked in. `select-rafter` updates the two workspaces
for local experiments; review the diff before committing a new default pin.
Keep workloads and competitor pins constant while testing a Rafter change.
Use a coherent `zraftz/rafter-qualification` component manifest for a stack
update; do not independently move each repository to its newest head. Both
workspaces must resolve exactly one selected source for each Rafter package.

Fairness changes must update the declared measurement contract when the timed
work changes. Preserve historical report contents and source identities.
Record unavoidable adapter differences and reject options that an engine would
ignore. The current default is nine in-memory repetitions and three durable
repetitions, so each three-engine comparison completes whole order rotations.
A one-run CI smoke proves execution and finite checks, not a ranking.

Builds and results are ignored. CI retains reports, raw results, and resolved
locks as artifacts. To keep local work on a development volume, put the checkout
there and set cache paths before building:

```sh
mkdir -p .cache/tmp .cache/cargo .cache/go-build .cache/go-mod
export TMPDIR="$PWD/.cache/tmp" CARGO_HOME="$PWD/.cache/cargo"
export CARGO_TARGET_DIR="$PWD/target"
export GOCACHE="$PWD/.cache/go-build" GOMODCACHE="$PWD/.cache/go-mod"
```

Use `cargo fmt --all`, `cargo fmt --manifest-path microbench/Cargo.toml`, and
`gofmt -w loadgen/*.go` for formatting. Keep tests separate from implementation.
