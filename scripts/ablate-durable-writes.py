"""Run a short, same-host durable write comparison with independent controls."""

import argparse
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

from benchctl.build import build
from benchctl.evidence import verify, write_json
from benchctl.paired import archive_build
from benchctl.report import render
from benchctl.runner import run_case
from benchctl.suite_plan import execution_plan, load_window_plan, mode_flags


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("data", type=Path)
    args = parser.parse_args()
    output, data = args.output.resolve(), args.data.resolve()
    output.mkdir(parents=True)
    data.mkdir(parents=True)
    build_dirs = {backend: data / f"build-{backend}" for backend in ("replace", "wal")}
    receipts = {}
    for backend, destination in build_dirs.items():
        build(backend, peer_group_commit=True, ordered_apply=True)
        receipts[backend] = archive_build(destination)
        write_json(output / f"build-{backend}.json", receipts[backend])

    variants = {
        "replace-inline": ("rafter", "replace", "inline"),
        "wal-inline": ("rafter", "wal", "inline"),
        "wal-worker": ("rafter", "wal", "worker"),
        "wal-messages": ("rafter", "wal", "messages"),
        "openraft": ("openraft", "wal", "inline"),
    }
    suite = {
        "arms": [(name, engine, 1, backend, 1, False, 8)
                 for name, (engine, backend, _) in variants.items()],
        "runs": len(variants),
        "rates": [0, 1000],
        "diagnostic_arms": list(variants),
        "diagnostic_rates": [0, 1000],
        "network_delays_ms": [0],
        "prior_mode": "inline",
        "candidate_mode": "inline",
        "prior_durable_completion_priority": False,
        "candidate_durable_completion_priority": False,
    }
    plan = execution_plan(suite)
    for case in plan:
        engine, _, mode = variants[case["arm"]]
        case["options"].update(mode_flags(mode, engine), duration=15, warmup=3)
    write_json(output / "plan.json", {
        "benchmark_sha": os.environ.get("GITHUB_SHA"),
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
            shutil.rmtree(data / name)
        except Exception as error:
            print(f"FAILED {name}: {error}", flush=True)
            failures.append({"case": name, "error": str(error)})

    write_json(output / "completion.json", {"failures": failures})
    render(output, output / "report.html")
    if failures:
        raise SystemExit(f"{len(failures)} cases failed; evidence retained")


if __name__ == "__main__":
    main()
