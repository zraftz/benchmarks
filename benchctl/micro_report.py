"""Small comparison tables; original per-process reports remain the evidence."""
import html
import json
import math
from pathlib import Path
from statistics import median

COMPARISON_CONTRACT = "three-voter-application-drain-v2"
COMPARISON_WORKLOADS = {"serial", "pipelined", "large_payload"}
COMPARISON_ENGINES = {"rafter", "raft-rs", "openraft"}


def validate_reports(reports: list[dict], binaries: list[str] | tuple[str, ...], *,
                     mode: str, require_contract: bool = False, pins: dict | None = None) -> None:
    """Bind each process output to its binary and compare the actual workloads."""
    if len(reports) != len(binaries):
        raise ValueError("microbenchmark process report count does not match binaries")
    for binary, report in zip(binaries, reports, strict=True):
        if report.get("library") != binary.removeprefix("bench-"):
            raise ValueError(f"microbenchmark library identity does not match {binary}")
        if pins is not None:
            library = report["library"]
            expected = (pins["rafter"]["rev"] if library.startswith("rafter")
                        else pins[library]["version"])
            if report.get("version", "").partition(" ")[0] != expected:
                raise ValueError(f"microbenchmark version does not match pin for {library}")
    if mode != "full":
        return
    if {r["library"] for r in reports} != COMPARISON_ENGINES:
        raise ValueError("full microbenchmark requires all three engines")
    reference = None
    for report in reports:
        workloads = report.get("workloads", [])
        if (len(workloads) != len(COMPARISON_WORKLOADS)
                or {w["name"] for w in workloads} != COMPARISON_WORKLOADS):
            raise ValueError("full microbenchmark workload set differs between engines")
        if require_contract and report.get("comparison_contract") != COMPARISON_CONTRACT:
            raise ValueError("microbenchmark comparison contract is missing or stale")
        actual = {
            "completion": report["commit_latency_definition"],
            "contract": report.get("comparison_contract"),
            "workloads": {
                w["name"]: {key: w[key] for key in ("proposals", "payload_bytes", "max_in_flight")}
                for w in workloads
            },
        }
        if reference is not None and actual != reference:
            raise ValueError("microbenchmark workloads or completion boundaries differ between engines")
        reference = actual


def summarize(runs: list[dict]) -> list[dict]:
    groups = {}
    expected = None
    for run in runs:
        keys = set()
        for report in run["results"]:
            for workload in report["workloads"]:
                key = (report["library"], workload["name"])
                if key in keys:
                    raise ValueError(f"duplicate microbenchmark workload: {key}")
                keys.add(key)
                values = (workload["proposals_per_s"], workload["elapsed_ms"],
                          workload["commit_latency_us"]["p50"], workload["commit_latency_us"]["p99"])
                if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in values):
                    raise ValueError("invalid microbenchmark measurement")
                if workload["proposals"] <= 0 or workload["elapsed_ms"] <= 0:
                    raise ValueError("empty microbenchmark workload")
                groups.setdefault(key, []).append((report, workload))
        if not keys or (expected is not None and keys != expected):
            raise ValueError("microbenchmark workload set changed between repetitions")
        expected = keys
    if not groups:
        raise ValueError("no microbenchmark results")
    rows = []
    for (library, workload), samples in sorted(groups.items()):
        for field in ("proposals", "payload_bytes", "max_in_flight"):
            if len({s[field] for _, s in samples}) != 1:
                raise ValueError(f"microbenchmark configuration changed: {field}")
        definitions = {r["commit_latency_definition"] for r, _ in samples}
        if len(definitions) != 1:
            raise ValueError("microbenchmark completion boundary changed")
        contracts = {r.get("comparison_contract") for r, _ in samples}
        if len(contracts) != 1:
            raise ValueError("microbenchmark burst completion contract changed")
        contract = contracts.pop()
        if len({r.get("version") for r, _ in samples}) != 1:
            raise ValueError("microbenchmark engine version changed between repetitions")
        limits = {json.dumps(r.get("replication_limits"), sort_keys=True) for r, _ in samples}
        if len(limits) != 1:
            raise ValueError("microbenchmark replication limits changed between repetitions")
        limits = json.loads(limits.pop())
        rates = [w["proposals_per_s"] for _, w in samples]
        rows.append({"library": library, "workload": workload, "runs": len(samples),
                     "proposals_per_s": {"min": min(rates), "median": median(rates), "max": max(rates)},
                     "p50_us": median(w["commit_latency_us"]["p50"] for _, w in samples),
                     "p99_us": median(w["commit_latency_us"]["p99"] for _, w in samples),
                     "completion": definitions.pop(),
                     **({"comparison_contract": contract}
                        if contract and workload in COMPARISON_WORKLOADS else {}),
                     **({"replication_limits": limits} if limits else {}),
                     **{k: samples[0][1][k] for k in ("proposals", "payload_bytes", "max_in_flight")}})
    return rows


def render(directory: Path, summary: dict) -> None:
    rows = []
    for row in summary["results"]:
        rates = row["proposals_per_s"]
        fields = [row["library"], row["workload"], row["runs"], f'{rates["median"]:,.0f}',
                  f'{rates["min"]:,.0f}–{rates["max"]:,.0f}', f'{row["p99_us"]:,.2f}']
        rows.append("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in fields) + "</tr>")
    revision = html.escape(summary["rafter"]["rev"])
    definitions = "".join(f'<li>{html.escape(r["library"])}: {html.escape(r["completion"])}</li>'
                          for r in summary["results"] if r["workload"] == "serial")
    current_contract = any(row.get("comparison_contract") == COMPARISON_CONTRACT
                           for row in summary["results"])
    burst_boundary = ("Each comparison burst waits for application on all three voters before the next burst. "
                      "Throughput includes that drain; per-proposal latency ends at leader-side completion."
                      if current_contract else "Historical burst-drain semantics; see the recorded benchmark source.")
    page = f'''<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>In-memory benchmarks</title>
<style>body{{font:16px/1.5 system-ui;max-width:1100px;margin:48px auto;padding:0 24px}}table{{border-collapse:collapse;width:100%}}td,th{{padding:12px;text-align:left;border-bottom:1px solid #ddd}}code{{overflow-wrap:anywhere}}</style>
<h1>In-memory benchmarks</h1><p>Rafter <code>{revision}</code></p>
<p>Three voters in one process. Memory storage; no disk syncs or network sockets. Values are medians across process runs.</p>
<p>{burst_boundary}</p>
<table><tr><th>Engine</th><th>Workload</th><th>Runs</th><th>Proposals/s</th><th>Min–max</th><th>p99 µs</th></tr>{''.join(rows)}</table>
<ul>{definitions}</ul><p><a href="report.json">JSON results</a> · <a href="provenance.json">Build and host</a></p></html>'''
    (directory / "report.html").write_text(page)


def verify_report(directory: Path) -> None:
    provenance = json.loads((directory / "provenance.json").read_text())
    if provenance["kind"] != "in-memory" or (directory / "failure.json").exists():
        raise ValueError("microbenchmark run failed or has an unknown kind")
    if json.loads((directory / "completion.json").read_text())["status"] != "passed":
        raise ValueError("microbenchmark run is incomplete")
    report = json.loads((directory / "report.json").read_text())
    if report["rafter"] != provenance["rafter"] or len(report["runs"]) != provenance["runs"]:
        raise ValueError("microbenchmark provenance mismatch")
    if provenance.get("schema", 1) >= 2:
        if (provenance.get("comparison_contract") != COMPARISON_CONTRACT
                or provenance.get("implementation_pins", {}).get("rafter") != provenance["rafter"]):
            raise ValueError("microbenchmark comparison provenance mismatch")
    from .microbench import MODES
    binaries = MODES[provenance["mode"]]
    if set(provenance["binaries"]) != set(binaries):
        raise ValueError("microbenchmark binary set does not match its mode")
    replay = []
    for index, run in enumerate(report["runs"]):
        order = list(binaries[index % len(binaries):] + binaries[:index % len(binaries)])
        if type(run["run"]) is not int or run["run"] != index + 1 or run["execution_order"] != order:
            raise ValueError("microbenchmark repetition order changed")
        reports = []
        for binary in run["execution_order"]:
            if binary not in provenance["binaries"]:
                raise ValueError("unknown benchmark binary")
            raw = json.loads((directory / f'run-{run["run"]}-{binary}.json').read_text())
            if (raw.get("library", "").startswith("rafter")
                    and raw.get("version") != provenance["rafter"]["rev"]):
                raise ValueError("Rafter benchmark identity does not match selected provenance")
            reports.append(raw)
        if provenance.get("schema", 1) >= 2:
            validate_reports(reports, run["execution_order"], mode=provenance["mode"],
                             require_contract=True, pins=provenance["implementation_pins"])
        replay.append({**run, "results": reports})
    if report["results"] != summarize(replay) or report["runs"] != replay:
        raise ValueError("microbenchmark aggregate does not match raw reports")
