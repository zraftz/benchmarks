"""Frozen Rafter integration settings and repetition-by-repetition qualification."""

from collections import defaultdict
import json
from pathlib import Path

from .evidence import write_json
from .summary import SERVICE_OBJECTIVE

SETTINGS = {
    "combine_peer_proposals": True,
    "peer_batch_size": 4,
    "max_inflight_appends": 8,
    "max_inflight_bytes": 4 * 1024 ** 2,
    "proposal_batch_wait_us": 0,
    "ordered_apply": True,
    "peer_message_stream": True,
    "pipelined_durability": False,
    "staged_raft_snapshot": False,
    "serialize_bulk_preparation": False,
}


def record_qualification(output: Path, plan: list[dict], failures: list[dict], *,
                         retained_log_comparison: bool = False) -> dict:
    failed = {row["case"] for row in failures}
    rows = []
    groups = defaultdict(list)
    for case in plan:
        options = case["options"]
        if options["diagnostics"]:
            continue
        result = output / case["name"] / "measurement.json"
        row = {
            "case": case["name"], "arm": case["arm"],
            "repetition": case["repetition"], "offered_per_second": options["rate"],
            "evidence_passed": case["name"] not in failed and result.is_file(),
            "qualifies": False,
        }
        if result.is_file():
            m = json.loads(result.read_text())
            row.update(
                writes_per_second=m["successful_ops_per_second"],
                p99_ms=m["success_latency"]["p99_ms"], p999_ms=m["success_latency"]["p999_ms"],
                unsent=m["not_issued"], errors=m["errors"], unknown=m["unknown"],
            )
            row["qualifies"] = (
                row["evidence_passed"]
                and row["writes_per_second"] * 100 >= options["rate"] * SERVICE_OBJECTIVE["minimum_achieved_percent"]
                and row["p99_ms"] <= SERVICE_OBJECTIVE["maximum_p99_ms"]
                and row["p999_ms"] <= SERVICE_OBJECTIVE["maximum_p999_ms"]
                and not (row["unsent"] or row["errors"] or row["unknown"])
            )
        rows.append(row)
        groups[case["arm"], options["rate"]].append(row["qualifies"])
    rate_rows = [
        {"arm": arm, "offered_per_second": rate, "passes": sum(passes), "repetitions": len(passes)}
        for (arm, rate), passes in sorted(groups.items())
    ]
    highest = {
        arm: max((rate for (name, rate), passes in groups.items() if name == arm and all(passes)), default=None)
        for arm, _ in groups
    }
    settings_field = "rafter_settings" if retained_log_comparison else "settings"
    report = {
        "schema": 1, settings_field: SETTINGS, "objective": SERVICE_OBJECTIVE,
        "highest_tested_qualifying_rate": highest, "rates": rate_rows, "repetitions": rows,
    }
    write_json(output / "service-qualification.json", report)
    title = "Retained-log durable service comparison" if retained_log_comparison else "Combined Rafter profile"
    lines = [
        f"# {title}", "",
        "Qualification requires at least 99% achieved, p99 ≤20 ms, p99.9 ≤50 ms, and zero unsent, errors, and unknown outcomes.",
        "", "| Arm | Offered/s | Rep | Writes/s | p99 ms | p99.9 ms | Unsent | Errors | Unknown | Pass |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in sorted(rows, key=lambda r: (r["arm"], r["offered_per_second"], r["repetition"])):
        fields = [row["arm"], row["offered_per_second"], row["repetition"]]
        fields.extend(f"{row[key]:.2f}" if key in row else "—" for key in ("writes_per_second", "p99_ms", "p999_ms"))
        fields.extend(row.get(key, "—") for key in ("unsent", "errors", "unknown"))
        fields.append("yes" if row["qualifies"] else "no")
        lines.append("| " + " | ".join(map(str, fields)) + " |")
    (output / "service-qualification.md").write_text("\n".join(lines) + "\n")
    return report
