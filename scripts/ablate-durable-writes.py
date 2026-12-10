"""Run same-host durable write benchmarks with predeclared cases."""

import argparse
import json
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

from benchctl.build import build
from benchctl.combined_profile import SETTINGS as COMBINED_SETTINGS, record_qualification
from benchctl.evidence import verify, write_json
from benchctl.paired import archive_build
from benchctl.report import render
from benchctl.runner import run_case
from benchctl.suite_plan import execution_plan, load_window_plan, mode_flags


COMBINED_QUALIFICATION_PROFILES = ("combined-profile", "combined-capacity-check", "combined-reopen-ablation")
FROZEN_PROFILES = (
    *COMBINED_QUALIFICATION_PROFILES, "combined-stall-diagnostic", "combined-reopen-diagnostic",
)
READY_WORK_PROFILES = ("ready-work", "ready-peer-batching", *COMBINED_QUALIFICATION_PROFILES)

WAL_INLINE = ("rafter", "wal", "inline")
REPLACE_INLINE = ("rafter", "replace", "inline")
WAL_MESSAGES = ("rafter", "wal", "messages")
OPENRAFT = ("openraft", "wal", "inline")

PROFILES = {
    "short": {
        "variants": {
            "replace-inline": REPLACE_INLINE,
            "wal-inline": WAL_INLINE,
            "wal-worker": ("rafter", "wal", "worker"),
            "wal-messages": WAL_MESSAGES,
            "openraft": OPENRAFT,
        },
        "repetitions": 5,
        "rates": [0, 1000],
        "diagnostic_rates": [0, 1000],
        "duration": 15,
        "warmup": 3,
    },
    "backend": {
        "variants": {
            "replace-inline": REPLACE_INLINE,
            "wal-inline": WAL_INLINE,
            "openraft": OPENRAFT,
            "openraft-async": OPENRAFT,
        },
        "repetitions": 4,
        "rates": [0, 1000],
        "diagnostic_rates": [0],
        "duration": 60,
        "warmup": 10,
    },
    "capacity": {
        "variants": {"wal-inline": WAL_INLINE},
        "repetitions": 3,
        "rates": [3000, 5000, 8000, 10000, 12000, 15000],
        "diagnostic_rates": [],
        "duration": 60,
        "warmup": 10,
    },
    "snapshot-tail": {
        "variants": {
            "no-snapshot": WAL_MESSAGES,
            "snapshot-only": WAL_MESSAGES,
            "snapshot-wal": WAL_MESSAGES,
            "snapshot-app": WAL_MESSAGES,
            "snapshot-both": WAL_MESSAGES,
        },
        "repetitions": 5,
        "rates": [8000],
        "diagnostic_rates": [8000],
        "duration": 40,
        "warmup": 8,
    },
    "capacity-batching": {
        "variants": {"ready-only": WAL_INLINE, "wait-100us": WAL_INLINE},
        "repetitions": 2,
        "rates": [0, 100, 1000, 3000, 5000, 8000],
        "diagnostic_rates": [0, 100, 1000, 3000, 5000, 8000],
        "duration": 20,
        "warmup": 4,
        "rotate_rates": True,
    },
    "coordinated-preparation": {
        "variants": {
            "snapshots-off": WAL_MESSAGES,
            "concurrent-preparation": WAL_MESSAGES,
            "serialized-preparation": WAL_MESSAGES,
        },
        "repetitions": 3,
        "rates": [1000, 8000],
        "diagnostic_rates": [1000, 8000],
        "duration": 32,
        "warmup": 6,
        "rotate_rates": True,
    },
    "combined-profile": {
        "variants": {"snapshots-off": WAL_MESSAGES, "intended-maintenance": WAL_MESSAGES},
        "repetitions": 3,
        "rates": [1000, 3000, 5000, 8000],
        "diagnostic_rates": [1000, 8000],
        "duration": 32,
        "warmup": 6,
        "rotate_rates": True,
    },
    "combined-capacity-check": {
        "variants": {"snapshots-off": WAL_MESSAGES, "intended-maintenance": WAL_MESSAGES},
        "repetitions": 3,
        "rates": [3000, 4000],
        "diagnostic_rates": [4000],
        "duration": 32,
        "warmup": 6,
        "rotate_rates": True,
    },
    "combined-reopen-ablation": {
        "variants": {
            "snapshots-off": WAL_MESSAGES,
            "reopen": WAL_MESSAGES,
            "reuse-publication": ("rafter", "wal-publication", "messages"),
        },
        "repetitions": 3,
        "rates": [3000, 4000],
        "diagnostic_rates": [4000],
        "diagnostic_arms": ["reopen", "reuse-publication"],
        "duration": 32,
        "warmup": 6,
        "rotate_rates": True,
    },
    "combined-reopen-diagnostic": {
        "variants": {"intended-maintenance": WAL_MESSAGES},
        "repetitions": 1,
        "rates": [4000],
        "diagnostic_rates": [4000],
        "duration": 32,
        "warmup": 6,
    },
    "combined-stall-diagnostic": {
        "variants": {"snapshots-off": WAL_MESSAGES},
        "repetitions": 1,
        "rates": [1000],
        "diagnostic_rates": [1000],
        "duration": 32,
        "warmup": 6,
    },
    "ready-peer-batching": {
        "variants": {"peer-batch-1": WAL_MESSAGES, "peer-batch-4": WAL_MESSAGES},
        "repetitions": 2,
        "rates": [3000, 8000],
        "diagnostic_rates": [3000, 8000],
        "duration": 20,
        "warmup": 4,
        "rotate_rates": True,
    },
    "ready-work": {
        "variants": {"separate-ready": WAL_MESSAGES, "combine-ready": WAL_MESSAGES},
        "repetitions": 3,
        "rates": [1000, 3000, 8000],
        "diagnostic_rates": [1000, 3000, 8000],
        "duration": 22,
        "warmup": 5,
        "rotate_rates": True,
    },
    "append-window-capacity": {
        "variants": {f"window-{size}": WAL_MESSAGES for size in (8, 16, 32)},
        "repetitions": 3,
        "rates": [3000, 8000],
        "diagnostic_rates": [3000, 8000],
        "duration": 20,
        "warmup": 4,
        "rotate_rates": True,
    },
    "staged-raft-snapshot": {
        "variants": {
            "snapshots-off": WAL_MESSAGES,
            "deferred-maintenance": WAL_MESSAGES,
            "staged-raft-snapshot": WAL_MESSAGES,
        },
        "repetitions": 4,
        "rates": [8000],
        "diagnostic_rates": [8000],
        "duration": 40,
        "warmup": 8,
    },
    "deferred-maintenance": {
        "variants": {
            "inline-maintenance": WAL_MESSAGES,
            "deferred-wal": WAL_MESSAGES,
            "staged-application": WAL_MESSAGES,
            "deferred-both": WAL_MESSAGES,
        },
        "repetitions": 4,
        "rates": [8000],
        "diagnostic_rates": [8000],
        "duration": 40,
        "warmup": 8,
    },
    "maintenance": {
        "variants": {
            "wal-retain": WAL_MESSAGES,
            "wal-reclaim": WAL_MESSAGES,
        },
        "repetitions": 2,
        "rates": [0, 8000],
        "diagnostic_rates": [8000],
        "diagnostic_arms": ["wal-reclaim"],
        "duration": 120,
        "warmup": 10,
    },
}


def profile_plan(profile: str) -> list[dict]:
    config = PROFILES[profile]
    variants = config["variants"]
    suite = {
        "arms": [(name, engine, 1, backend, 1, False, 8)
                 for name, (engine, backend, _) in variants.items()],
        "runs": config["repetitions"],
        "rates": config["rates"],
        "rotate_rates": config.get("rotate_rates", False),
        "diagnostic_arms": config.get("diagnostic_arms", list(variants)),
        "diagnostic_rates": config["diagnostic_rates"],
        "network_delays_ms": [0],
        "prior_mode": "inline",
        "candidate_mode": "inline",
        "prior_durable_completion_priority": False,
        "candidate_durable_completion_priority": False,
    }
    plan = execution_plan(suite)
    if profile in ("combined-capacity-check", "combined-reopen-ablation"):
        # At 3,000, only maintenance arms participate in the regression check.
        plan = [case for case in plan
                if case["options"]["rate"] != 3000 or case["arm"] != "snapshots-off"]
    for case in plan:
        engine, _, mode = variants[case["arm"]]
        options = case["options"]
        options.update(mode_flags(mode, engine), duration=config["duration"], warmup=config["warmup"])
        if profile == "backend" and options["rate"] == 1000:
            options.update(duration=30, warmup=6)
        if case["arm"] == "wal-reclaim":
            options["snapshot_interval_entries"] = 100_000
        if profile == "maintenance" and options["diagnostics"]:
            options.update(duration=300, sample_live_storage=True)
        if profile == "snapshot-tail":
            arm = case["arm"]
            if arm != "no-snapshot":
                options["snapshot_interval_entries"] = 100_000
            # A fresh, 70-second store at 8,000 x 512-byte writes stays well
            # below 1 GiB even with record overhead. Verify no rotations or
            # application checkpoints occurred in the deferred arms.
            if arm not in ("snapshot-wal", "snapshot-both"):
                options["wal_reclamation_bytes"] = 1024 ** 3
            if arm not in ("snapshot-app", "snapshot-both"):
                options["application_checkpoint_bytes"] = 1024 ** 3
                options["require_application_checkpoint"] = False
            if options["diagnostics"]:
                options.update(duration=60, warmup=10, trace_slowest_per_second=True)
        if profile in FROZEN_PROFILES:
            options.update(COMBINED_SETTINGS)
            rate = options["rate"]
            active = case["arm"] != "snapshots-off"
            if active:
                # Preserve repeated maintenance at lower rates with the same
                # thresholds for every repetition of that offered rate.
                interval, mib = {
                    1000: (12_000, 8), 3000: (34_000, 24), 4000: (45_500, 32),
                    5000: (57_000, 40), 8000: (100_000, 64),
                }[rate]
                options.update(snapshot_interval_entries=interval,
                               application_checkpoint_bytes=mib * 1024 ** 2,
                               wal_reclamation_bytes=mib * 1024 ** 2,
                               wal_retirement_budget_bytes=512 * 1024 ** 2,
                               background_checkpoint=True,
                               require_application_checkpoint=False)
            if options["diagnostics"]:
                stall_trace = not active and rate == 1000
                duration = 300 if profile == "combined-stall-diagnostic" else (180 if stall_trace else 75)
                options.update(duration=duration, warmup=8,
                               trace_client_queue=profile != "combined-stall-diagnostic",
                               trace_slowest_per_second=True,
                               trace_durability_spans=True, kernel_stall_trace=stall_trace,
                               sample_live_storage=active)
        if profile in ("coordinated-preparation", "ready-work", "ready-peer-batching"):
            options.update(max_inflight_bytes=4 * 1024 ** 2, proposal_batch_wait_us=0)
            if options["diagnostics"]:
                options.update(trace_client_queue=True, trace_durability_spans=True,
                               trace_slowest_per_second=True)
        if profile in ("ready-work", "ready-peer-batching"):
            options["combine_peer_proposals"] = case["arm"] != "separate-ready"
            if profile == "ready-peer-batching":
                options["peer_batch_size"] = int(case["arm"].removeprefix("peer-batch-"))
            if options["diagnostics"]:
                options.update(duration=30, warmup=5)
        if profile == "coordinated-preparation":
            active = case["arm"] != "snapshots-off"
            low_rate = options["rate"] == 1000
            if active:
                # Scale maintenance frequency for the lower load point. Both
                # active arms use identical thresholds at each offered rate.
                threshold = (8 if low_rate else 64) * 1024 ** 2
                options.update(
                    snapshot_interval_entries=12_000 if low_rate else 100_000,
                    application_checkpoint_bytes=threshold,
                    wal_reclamation_bytes=threshold,
                    wal_retirement_budget_bytes=512 * 1024 ** 2,
                    background_checkpoint=True,
                    staged_raft_snapshot=True,
                    serialize_bulk_preparation=case["arm"] == "serialized-preparation",
                    require_application_checkpoint=False,
                )
            if options["diagnostics"]:
                options.update(
                    duration=(65 if low_rate else 120) if active else 40,
                    warmup=8,
                    sample_live_storage=True,
                )
        if profile == "capacity-batching":
            if case["arm"] == "wait-100us":
                options["proposal_batch_wait_us"] = 100
            if options["diagnostics"]:
                options["trace_client_queue"] = True
        if profile == "append-window-capacity":
            options.update(
                max_inflight_appends=int(case["arm"].removeprefix("window-")),
                max_inflight_bytes=4 * 1024 ** 2,
            )
            if options["diagnostics"]:
                options["trace_client_queue"] = True
        if profile == "staged-raft-snapshot":
            arm = case["arm"]
            if arm != "snapshots-off":
                options.update(
                    snapshot_interval_entries=100_000,
                    background_checkpoint=True,
                    wal_retirement_budget_bytes=512 * 1024 ** 2,
                    staged_raft_snapshot=arm == "staged-raft-snapshot",
                    require_application_checkpoint=False,
                )
            if options["diagnostics"]:
                options.update(
                    duration=60 if arm == "snapshots-off" else 180,
                    warmup=10,
                    trace_client_queue=True,
                    trace_slowest_per_second=True,
                    sample_live_storage=True,
                )
        if profile == "deferred-maintenance":
            arm = case["arm"]
            options["snapshot_interval_entries"] = 100_000
            if arm in ("deferred-wal", "deferred-both"):
                options["wal_retirement_budget_bytes"] = 512 * 1024 ** 2
            if arm in ("staged-application", "deferred-both"):
                options["background_checkpoint"] = True
                # A valid bounded preparation can be abandoned under load.
                # Keep the counters, and verify actual publication separately.
                options["require_application_checkpoint"] = False
            if options["diagnostics"]:
                options.update(duration=60, warmup=10, trace_slowest_per_second=True, sample_live_storage=True)
    return plan


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("data", type=Path)
    parser.add_argument("--profile", choices=PROFILES, default="short")
    args = parser.parse_args()
    output, data = args.output.resolve(), args.data.resolve()
    output.mkdir(parents=True)
    data.mkdir(parents=True)
    variants = PROFILES[args.profile]["variants"]
    build_dirs = {backend: data / f"build-{backend}"
                  for backend in sorted({variant[1] for variant in variants.values()})}
    receipts = {}
    for backend, destination in build_dirs.items():
        reuse_publication = backend == "wal-publication"
        build("wal" if reuse_publication else backend, peer_group_commit=True, ordered_apply=True,
              reuse_published_snapshot=reuse_publication)
        receipts[backend] = archive_build(destination)
        write_json(output / f"build-{backend}.json", receipts[backend])

    plan = profile_plan(args.profile)
    write_json(output / "plan.json", {
        "benchmark_sha": os.environ.get("GITHUB_SHA"),
        "profile": args.profile,
        "purpose": "exploratory same-host ablation, with diagnostics in separate cases",
        "variants": variants,
        "windows": load_window_plan(plan),
        "cases": plan,
    })

    failures = []
    for case in plan:
        name = case["name"]
        engine, backend, _ = variants[case["arm"]]
        print(f"Running {name}", flush=True)
        directory = output / name
        try:
            run_case(engine, directory, data / name, SimpleNamespace(**case["options"]),
                     command=[str(build_dirs[backend] / f"raft-bench-{engine}")],
                     build_receipt=receipts[backend])
            verdict = verify(directory)
            if verdict["status"] != "passed":
                raise RuntimeError(str(verdict))
            if args.profile in ("append-window-capacity", "coordinated-preparation",
                                "ready-work", "ready-peer-batching", *FROZEN_PROFILES):
                after = json.loads((directory / "after-measurement-status.json").read_text())
                for response in after.values():
                    settings = response["info"]["adapter_settings"]
                    for field in ("max_inflight_appends", "max_inflight_bytes"):
                        if settings[field] != case["options"][field]:
                            raise RuntimeError(f"runtime {field} differs from the requested window")
            ready_work_rate = 3000 if args.profile in COMBINED_QUALIFICATION_PROFILES else 8000
            if args.profile in READY_WORK_PROFILES and case["options"]["rate"] >= ready_work_rate:
                before = json.loads((directory / "before.json").read_text())
                node, leader = next((node, response["info"]) for node, response in after.items()
                                    if response["info"]["leader"])
                prior = before[node]["info"]["engine"]["ready_combination"]["batches"]
                combined = leader["engine"]["ready_combination"]["batches"] - prior
                if bool(combined) != case["options"]["combine_peer_proposals"]:
                    raise RuntimeError("leader mixed-step activity differs from the requested policy")
                if args.profile in ("ready-peer-batching", *COMBINED_QUALIFICATION_PROFILES):
                    sizes = leader["peer_batch_sizes"]
                    prior_sizes = before[node]["info"]["peer_batch_sizes"]
                    observed = {int(size) for size, count in sizes.items()
                                if count > prior_sizes.get(size, 0)}
                    cap = case["options"]["peer_batch_size"]
                    if any(size > cap for size in observed) or (cap > 1 and not any(size > 1 for size in observed)):
                        raise RuntimeError("leader ready peer batches did not exercise the requested cap")
                if args.profile == "combined-reopen-ablation" and case["options"]["diagnostics"]:
                    stage = "wal_published_snapshot_reference" if backend == "wal-publication" else "wal_snapshot_reference"
                    prior = before[node]["info"]["engine"]["persistence_diagnostics"][stage]["calls"]
                    if leader["engine"]["persistence_diagnostics"][stage]["calls"] <= prior:
                        raise RuntimeError(f"leader did not exercise {stage} during measurement")
            if args.profile == "combined-stall-diagnostic" and case["options"]["diagnostics"]:
                trace = json.loads((directory / "stall-kernel.json").read_text())
                if trace["status"] != "captured" or not trace.get("captures"):
                    raise RuntimeError(f"kernel trace was not retained: {trace.get('error')}")
            if case["options"].get("background_checkpoint", False):
                observed = json.loads((directory / "snapshot-after-scenario.json").read_text())
                before = json.loads((directory / "before.json").read_text())
                leader_id, leader = next(
                    (node, response["info"])
                    for node, response in observed.items()
                    if response["info"]["leader"]
                )
                baseline = before[leader_id]["info"]
                if (leader["application"]["checkpoint_worker"]["published"]
                        <= baseline["application"]["checkpoint_worker"]["published"]):
                    raise RuntimeError("leader did not publish a staged application checkpoint")
                if args.profile in ("staged-raft-snapshot", "coordinated-preparation", *FROZEN_PROFILES):
                    wal = leader["engine"]["wal_retirement"]
                    if wal["completed"] <= baseline["engine"]["wal_retirement"]["completed"]:
                        raise RuntimeError("leader did not retire a WAL generation on the worker")
                    if case["options"].get("staged_raft_snapshot", False):
                        worker = leader["engine"]["snapshot_worker"]
                        if worker["published"] <= baseline["engine"]["snapshot_worker"]["published"]:
                            raise RuntimeError("leader did not publish a staged Raft snapshot")
            shutil.rmtree(data / name)
        except Exception as error:
            print(f"FAILED {name}: {error}", flush=True)
            failures.append({"case": name, "error": str(error)})

    write_json(output / "completion.json", {"failures": failures})
    qualification = None
    if args.profile in COMBINED_QUALIFICATION_PROFILES:
        qualification = record_qualification(output, plan, failures)
    render(output, output / "report.html")
    if failures:
        raise SystemExit(f"{len(failures)} cases failed; evidence retained")
    gate_arm = {"combined-capacity-check": "intended-maintenance",
                "combined-reopen-ablation": "reuse-publication"}.get(args.profile)
    if gate_arm is not None:
        reference = next(row for row in qualification["rates"]
                         if row["arm"] == gate_arm and row["offered_per_second"] == 3000)
        if reference["passes"] != reference["repetitions"]:
            raise SystemExit("The 3,000-write maintenance reference missed the service objective; evidence retained")


if __name__ == "__main__":
    main()
