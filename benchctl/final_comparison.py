"""Predeclared final competitor comparison; no adaptive tuning or case selection.

The retained-log comparison, Rafter maintenance qualification, and diagnostic
cases have separate purposes. In particular, closed-loop saturation has no
offered-rate service qualification and diagnostics never contribute to medians.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import html
import json
import math
import os
from pathlib import Path
import shutil
from statistics import median
from types import SimpleNamespace
import uuid

from .combined_profile import SETTINGS
from .evidence import write_json
from .suite_plan import execution_plan, load_window_plan
from .summary import SERVICE_OBJECTIVE


ARMS = (
    ("rafter-wal", "rafter"),
    ("raft-rs", "raft-rs"),
    ("openraft", "openraft"),
    ("openraft-async", "openraft"),
)
RATES = (100, 1000, 3000, 4000, 8000, 0)
REPETITIONS = 4
MAINTENANCE_REPETITIONS = 3
MAINTENANCE = {3000: (34_000, 24), 4000: (45_500, 32)}
LIMITATIONS = [
    "Three processes share one host and one volume; these are not three physical hosts.",
    "The competitor comparison retains logs with snapshots disabled; it does not compare bounded-storage operation.",
    "Rafter maintenance is a separate qualification because equivalent competitor maintenance adapters are not implemented.",
    "The libraries' integrations, storage, codecs, and scheduling differ; the adapters are not upstream-reviewed tuning.",
    "Rafter reuses durable snapshot references through an opt-in build feature; actual reopen retains full verification.",
    "Every available timing repetition is retained. Missing or invalid evidence prevents an aggregate from being eligible.",
    "Saturation is closed loop. It is excluded from offered-rate capacity qualification, as are all diagnostic cases.",
    "Service-objective failures remain visible and do not stop the remaining comparison cases.",
]


def _suite(arms: tuple, rates: tuple, runs: int, *, diagnostic: bool = False) -> dict:
    return {
        "arms": [(label, engine, 1, "final", 1, False, 8) for label, engine in arms],
        "runs": runs,
        "rates": [] if diagnostic else list(rates),
        "diagnostic_rates": list(rates) if diagnostic else [],
        "diagnostic_arms": [label for label, _ in arms],
        "rotate_rates": True,
        "network_delays_ms": [0],
        "prior_mode": "inline",
        "candidate_mode": "inline",
        "prior_durable_completion_priority": False,
        "candidate_durable_completion_priority": False,
    }


def comparison_plan() -> list[dict]:
    phases = (
        ("retained-log", _suite(ARMS, RATES, REPETITIONS)),
        ("maintenance", _suite((("rafter-maintenance", "rafter"),),
                               tuple(MAINTENANCE), MAINTENANCE_REPETITIONS)),
        ("diagnostic", _suite(ARMS, (1000,), 1, diagnostic=True)),
    )
    plan = []
    for phase, suite in phases:
        for case in execution_plan(suite):
            options = case["options"]
            options.update(duration=32, warmup=6)
            if options["rate"] == 0:
                options.update(duration=60, warmup=10)
            if case["implementation"] == "rafter":
                options.update(SETTINGS)
            if phase == "maintenance":
                interval, mib = MAINTENANCE[options["rate"]]
                options.update(
                    snapshot_interval_entries=interval,
                    application_checkpoint_bytes=mib * 1024 ** 2,
                    wal_reclamation_bytes=mib * 1024 ** 2,
                    wal_retirement_budget_bytes=512 * 1024 ** 2,
                    background_checkpoint=True,
                    require_application_checkpoint=False,
                )
            if phase == "diagnostic":
                options.update(duration=45, warmup=8, trace_client_queue=True,
                               trace_slowest_per_second=True,
                               trace_durability_spans=case["implementation"] == "rafter")
            ordinal = len(plan) + 1
            case.update(ordinal=ordinal, phase=phase,
                        name=f"{ordinal:03d}-{phase}-{case['name'].split('-', 1)[1]}")
            plan.append(case)
    return plan


def plan_receipt() -> dict:
    plan = comparison_plan()
    return {
        "schema": 1,
        "suite_kind": "final-competitor-comparison",
        "benchmark_sha": os.environ.get("GITHUB_SHA"),
        "purpose": "A frozen, same-host final comparison; no adaptive tuning, filtering, or retries.",
        "rafter_settings": {**SETTINGS, "hard_state_backend": "wal",
                            "peer_group_commit": True, "reuse_published_snapshot": True},
        "service_objective": SERVICE_OBJECTIVE,
        "client_pending_slots": 64,
        "maintenance_thresholds": {str(rate): {"snapshot_interval_entries": interval,
                                               "checkpoint_and_reclamation_mib": mib}
                                   for rate, (interval, mib) in MAINTENANCE.items()},
        "limitations": LIMITATIONS,
        "windows": load_window_plan(plan),
        "cases": plan,
    }


def case_result(output: Path, case: dict, failed: set[str]) -> dict:
    path = output / case["name"] / "measurement.json"
    applicable = case["measurement_mode"] == "timing" and case["options"]["rate"] > 0
    row = {
        "case": case["name"], "phase": case["phase"], "arm": case["arm"],
        "implementation": case["implementation"], "repetition": case["repetition"],
        "measurement_mode": case["measurement_mode"],
        "offered_per_second": case["options"]["rate"],
        "evidence_passed": path.is_file() and case["name"] not in failed,
        "service_objective_applicable": applicable,
        "qualifies": False if applicable else None,
    }
    if not path.is_file():
        row["measurement_error"] = "measurement.json is missing"
        return row
    try:
        m = json.loads(path.read_text())
        row.update(
            writes_per_second=m["successful_ops_per_second"],
            p99_ms=m["success_latency"]["p99_ms"],
            p999_ms=m["success_latency"]["p999_ms"],
            unsent=m["not_issued"], errors=m["errors"], unknown=m["unknown"],
        )
        for key in ("writes_per_second", "p99_ms", "p999_ms", "unsent", "errors", "unknown"):
            value = row[key]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                raise ValueError(f"invalid measurement field: {key}")
        if any(not isinstance(row[key], int) for key in ("unsent", "errors", "unknown")):
            raise ValueError("request outcome counts must be integers")
    except (KeyError, TypeError, ValueError) as error:
        for key in ("writes_per_second", "p99_ms", "p999_ms", "unsent", "errors", "unknown"):
            row.pop(key, None)
        row.update(evidence_passed=False, measurement_error=str(error))
        return row
    if applicable:
        row["qualifies"] = bool(
            row["evidence_passed"]
            and row["writes_per_second"] * 100 >= row["offered_per_second"] * SERVICE_OBJECTIVE["minimum_achieved_percent"]
            and row["p99_ms"] <= SERVICE_OBJECTIVE["maximum_p99_ms"]
            and row["p999_ms"] <= SERVICE_OBJECTIVE["maximum_p999_ms"]
            and not (row["unsent"] or row["errors"] or row["unknown"])
        )
    return row


def summarize(output: Path, plan: list[dict], failures: list[dict]) -> dict:
    failed = {item["case"] for item in failures}
    rows = [case_result(output, case, failed) for case in plan]
    grouped = defaultdict(list)
    for row in rows:
        if row["measurement_mode"] == "timing":
            grouped[row["phase"], row["arm"], row["offered_per_second"]].append(row)
    groups = []
    highest = defaultdict(dict)
    for (phase, arm, rate), repetitions in sorted(grouped.items()):
        complete = all(row["evidence_passed"] for row in repetitions)
        group = {
            "phase": phase, "arm": arm, "offered_per_second": rate,
            "load_mode": "fixed-rate" if rate else "closed-loop-saturation",
            "expected_repetitions": len(repetitions),
            "evidence_passes": sum(row["evidence_passed"] for row in repetitions),
            "aggregate_eligible": complete,
            "service_passes": sum(row["qualifies"] is True for row in repetitions) if rate else None,
            "all_repetitions_qualify": all(row["qualifies"] is True for row in repetitions) if rate else None,
            "cases": [row["case"] for row in repetitions],
        }
        for key in ("writes_per_second", "p99_ms", "p999_ms", "unsent", "errors", "unknown"):
            values = [row[key] for row in repetitions if key in row]
            # Never turn the surviving subset into an apparent complete median.
            group["median_" + key] = median(values) if complete else None
            group["min_" + key] = min(values) if complete else None
            group["max_" + key] = max(values) if complete else None
        groups.append(group)
        highest[phase].setdefault(arm, None)
        if rate and group["all_repetitions_qualify"]:
            highest[phase][arm] = max(highest[phase][arm] or 0, rate)
    return {
        "schema": 1, "suite_kind": "final-competitor-comparison",
        "objective": SERVICE_OBJECTIVE,
        "aggregation": "Medians and ranges of all declared timing repetitions, only when all have valid evidence.",
        "highest_tested_qualifying_rate": dict(highest),
        "groups": groups,
        "repetitions": [row for row in rows if row["measurement_mode"] == "timing"],
        "diagnostic_repetitions": [row for row in rows if row["measurement_mode"] == "diagnostic"],
        "evidence_passes": sum(row["evidence_passed"] for row in rows),
        "expected_cases": len(plan), "failures": failures, "limitations": LIMITATIONS,
    }


def _number(value) -> str:
    return "—" if value is None else f"{value:,.2f}"


def _group_table(groups: list[dict]) -> list[str]:
    lines = [
        "| Arm | Offered/s | Repetitions | Evidence passed | Median writes/s | Median p99 ms | Median p99.9 ms | Unsent range | Service passes |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for g in groups:
        n = g["expected_repetitions"]
        unsent = (f"{g['min_unsent']}–{g['max_unsent']}" if g["aggregate_eligible"] else "incomplete")
        service = f"{g['service_passes']}/{n}" if g["offered_per_second"] else "not applicable"
        fields = [g["arm"], g["offered_per_second"] or "saturation", n,
                  f"{g['evidence_passes']}/{n}", _number(g["median_writes_per_second"]),
                  _number(g["median_p99_ms"]), _number(g["median_p999_ms"]), unsent, service]
        lines.append("| " + " | ".join(map(str, fields)) + " |")
    return lines


def _replace_json(path: Path, value: dict) -> None:
    """Replace a derived suite record; never modify sealed case evidence."""
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    write_json(temporary, value)
    os.replace(temporary, path)


def write_reports(output: Path, report: dict) -> None:
    _replace_json(output / "final-comparison.json", report)
    lines = ["# Final competitor comparison", "",
             "All timing cases use 512-byte values, 64 workers, 64 pending slots, and three replicas sharing one host and volume.", "",
             "Fixed-rate qualification requires at least 99% achieved, p99 ≤20 ms, p99.9 ≤50 ms, and zero unsent, errors, and unknown outcomes in every repetition.", "",
             f"Evidence passed: {report['evidence_passes']}/{report['expected_cases']} cases. Evidence/recovery checks and service-objective results are separate.", ""]
    for phase, title in (("retained-log", "Retained-log competitor comparison"),
                         ("maintenance", "Separate Rafter maintenance qualification")):
        lines.extend(["## " + title, ""])
        lines.extend(_group_table([g for g in report["groups"] if g["phase"] == phase]))
        lines.extend(["", "Highest tested rate passing every repetition:", ""])
        for arm, rate in sorted(report["highest_tested_qualifying_rate"].get(phase, {}).items()):
            lines.append(f"- {arm}: {rate if rate is not None else 'none of the tested rates'}")
        lines.append("")
    lines.extend(["## Every timing repetition", "",
                  "| Phase | Arm | Offered/s | Rep | Writes/s | p99 ms | p99.9 ms | Unsent | Errors | Unknown | Evidence | Service |",
                  "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|"])
    for row in report["repetitions"]:
        fields = [row["phase"], row["arm"], row["offered_per_second"] or "saturation", row["repetition"]]
        fields.extend(_number(row.get(k)) for k in ("writes_per_second", "p99_ms", "p999_ms"))
        fields.extend(row.get(k, "—") for k in ("unsent", "errors", "unknown"))
        fields.append("pass" if row["evidence_passed"] else "FAIL")
        fields.append("not applicable" if row["qualifies"] is None else ("pass" if row["qualifies"] else "FAIL"))
        lines.append("| " + " | ".join(map(str, fields)) + " |")
    lines.extend(["", "## Diagnostic cases", "",
                  "Diagnostic timings are retained separately and excluded from every aggregate and service-capacity claim.", ""])
    for row in report["diagnostic_repetitions"]:
        lines.append(f"- {row['case']}: evidence {'passed' if row['evidence_passed'] else 'FAILED'}; "
                     f"{_number(row.get('writes_per_second'))} writes/s, "
                     f"p99 {_number(row.get('p99_ms'))} ms, unsent {row.get('unsent', '—')}.")
    lines.extend(["", "## Scope", "", *("- " + item for item in LIMITATIONS), ""])
    if report["failures"]:
        lines.extend(["## Evidence failures", ""])
        lines.extend(f"- {item['case']}: {item['error']}" for item in report["failures"])
        lines.append("")
    markdown = "\n".join(lines)
    (output / "final-comparison.md").write_text(markdown)
    # A standalone HTML companion without a third-party Markdown dependency.
    body = []
    table = []
    for line in lines + [""]:
        if line.startswith("|"):
            cells = [part.strip() for part in line.strip("|").split("|")]
            if all(set(cell) <= set("-:") for cell in cells):
                continue
            tag = "th" if not table else "td"
            table.append("<tr>" + "".join(f"<{tag}>{html.escape(cell)}</{tag}>" for cell in cells) + "</tr>")
            continue
        if table:
            body.append("<div class='table'><table>" + "".join(table) + "</table></div>")
            table = []
        if line.startswith("## "):
            body.append("<h2>" + html.escape(line[3:]) + "</h2>")
        elif line.startswith("# "):
            body.append("<h1>" + html.escape(line[2:]) + "</h1>")
        elif line:
            body.append("<p>" + html.escape(line) + "</p>")
    page = ("<!doctype html><html lang='en'><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
            "<title>Final competitor comparison</title><style>body{font:15px/1.5 system-ui;margin:40px auto;padding:0 24px;max-width:1500px;color:#202020}"
            "table{border-collapse:collapse;width:100%;white-space:nowrap}th,td{padding:8px;border-bottom:1px solid #ddd;text-align:left}"
            "th{background:#f4f4f4}.table{overflow:auto}p{max-width:1100px}</style>" + "".join(body) + "</html>")
    (output / "final-comparison.html").write_text(page)


def profile_activity(directory: Path, case: dict, receipt: dict) -> dict:
    """Check requested Rafter settings and actual maintenance, outside sealed files."""
    if case["implementation"] != "rafter":
        return {"status": "not-applicable"}
    if not (receipt.get("reuse_published_snapshot") and receipt.get("peer_group_commit")
            and receipt.get("ordered_apply") and receipt.get("rafter_hard_state_backend") == "wal"):
        raise RuntimeError("Rafter build receipt does not describe the frozen reuse-enabled WAL profile")
    before = json.loads((directory / "before.json").read_text())
    after = json.loads((directory / "after-measurement-status.json").read_text())
    options = case["options"]
    for response in after.values():
        info = response["info"]
        settings = info["adapter_settings"]
        for field in ("max_inflight_appends", "max_inflight_bytes", "proposal_batch_wait_us",
                      "combine_peer_proposals", "staged_raft_snapshot", "serialize_bulk_preparation"):
            if settings[field] != options[field]:
                raise RuntimeError(f"runtime {field} differs from the frozen profile")
        for field in ("ordered_apply", "peer_message_stream", "combine_peer_proposals"):
            if info[field] != options[field]:
                raise RuntimeError(f"runtime {field} differs from the frozen profile")
    node, leader = next((node, response["info"]) for node, response in after.items()
                        if response["info"]["leader"])
    baseline = before[node]["info"]
    combinations = leader["engine"]["ready_combination"]["batches"] - baseline["engine"]["ready_combination"]["batches"]
    observed = {int(size) for size, count in leader["peer_batch_sizes"].items()
                if count > baseline["peer_batch_sizes"].get(size, 0)}
    if any(size > options["peer_batch_size"] for size in observed):
        raise RuntimeError("observed peer batch exceeded the frozen cap")
    if options["rate"] == 0 or options["rate"] >= 3000:
        if combinations <= 0 or not any(size > 1 for size in observed):
            raise RuntimeError("loaded Rafter case did not exercise combined work and peer batching")
    activity = {"status": "passed", "leader": node, "combined_batches": combinations,
                "observed_peer_batch_sizes": sorted(observed)}
    if case["phase"] == "maintenance":
        observed_after = json.loads((directory / "snapshot-after-scenario.json").read_text())
        maintenance = {}
        for node_id, response in observed_after.items():
            info = response["info"]
            prior = before[node_id]["info"]
            worker = info["application"]["checkpoint_worker"]
            wal = info["engine"]["wal_retirement"]
            compactions = info["snapshot_compaction"]["completed"] - prior["snapshot_compaction"]["completed"]
            checkpoints = worker["published"] - prior["application"]["checkpoint_worker"]["published"]
            retirements = wal["completed"] - prior["engine"]["wal_retirement"]["completed"]
            maintenance[node_id] = {"compactions": compactions, "checkpoints": checkpoints,
                                    "wal_retirements": retirements,
                                    "checkpoint_abandonments": worker["abandoned"],
                                    "wal_retirement_failures": wal["failures"],
                                    "wal_pending_bytes": wal["pending_bytes"]}
            if compactions <= 0 or checkpoints <= 0 or retirements <= 0:
                raise RuntimeError(f"node {node_id} did not exercise every required maintenance stage")
            if wal["failures"]:
                raise RuntimeError(f"node {node_id} reported a WAL retirement failure")
        activity["maintenance"] = maintenance
    return activity


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("results/final-comparison"))
    parser.add_argument("--data-root", type=Path, default=Path(".cache/final-comparison-data"))
    parser.add_argument("--plan-only", action="store_true", help="Print the predeclared plan without building or running anything")
    parser.add_argument("--report-only", action="store_true", help="Regenerate reports from the retained plan and completion record")
    args = parser.parse_args()
    if args.plan_only and args.report_only:
        parser.error("--plan-only and --report-only are mutually exclusive")
    declared = plan_receipt()
    if args.plan_only:
        print(json.dumps(declared, indent=2, sort_keys=True))
        return
    output, data = args.output.resolve(), args.data_root.resolve()
    if args.report_only:
        plan = json.loads((output / "plan.json").read_text())["cases"]
        completion = json.loads((output / "completion.json").read_text())
        write_reports(output, summarize(output, plan, completion["failures"]))
        return

    from .build import build
    from .evidence import verify
    from .paired import archive_build
    from .runner import run_case

    output.mkdir(parents=True, exist_ok=False)
    data.mkdir(parents=True, exist_ok=True)
    write_json(output / "plan.json", declared)
    plan = declared["cases"]
    failures, activity = [], {}
    completed = []
    exhausted = False
    try:
        build("wal", peer_group_commit=True, ordered_apply=True, reuse_published_snapshot=True)
        binaries = data / "build-final"
        receipt = archive_build(binaries)
        write_json(output / "build.json", receipt)
        for case in plan:
            name = case["name"]
            print(f"Running {name}", flush=True)
            directory = output / name
            try:
                run_case(case["implementation"], directory, data / name,
                         SimpleNamespace(**case["options"]),
                         command=[str(binaries / f"raft-bench-{case['implementation']}")],
                         build_receipt=receipt)
                verdict = verify(directory)
                if verdict["status"] != "passed":
                    raise RuntimeError(str(verdict))
                activity[name] = profile_activity(directory, case, receipt)
                shutil.rmtree(data / name)
            except Exception as error:
                failures.append({"case": name, "error": str(error)})
                print(f"EVIDENCE FAILED {name}: {error}", flush=True)
            completed.append(name)
            _replace_json(output / "progress.json", {"completed": completed, "failures": failures})
            row = case_result(output, case, {item["case"] for item in failures})
            print("Finished " + json.dumps(row, sort_keys=True), flush=True)
        exhausted = True
    except Exception as error:
        failures.append({"case": "suite:setup", "error": str(error)})
        raise
    finally:
        write_json(output / "profile-activity.json", activity)
        write_json(output / "completion.json", {"plan_exhausted": exhausted, "completed": completed,
                                                "failures": failures})
        write_reports(output, summarize(output, plan, failures))
    if failures:
        raise SystemExit(f"{len(failures)} cases failed evidence or activity verification; all remaining cases were attempted")
    print(f"Final comparison: {output / 'final-comparison.md'}", flush=True)


if __name__ == "__main__":
    main()
