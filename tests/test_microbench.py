import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from benchctl.microbench import run_microbench
from benchctl.micro_report import COMPARISON_CONTRACT, summarize, validate_reports


def sample(rate):
    return {"run": 1, "results": [{"library": "rafter", "commit_latency_definition": "proposal to apply",
            "workloads": [{"name": "serial", "proposals": 100, "payload_bytes": 512, "max_in_flight": 1,
                           "elapsed_ms": 1000 / rate, "proposals_per_s": rate,
                           "commit_latency_us": {"p50": 1, "p99": 2}}]}]}


def comparison_reports():
    reports = []
    for name in ("rafter", "raft-rs", "openraft"):
        report = copy.deepcopy(sample(100)["results"][0])
        report["library"] = name
        report["comparison_contract"] = COMPARISON_CONTRACT
        template = report["workloads"][0]
        report["workloads"] = [{**copy.deepcopy(template), "name": workload}
                               for workload in ("serial", "pipelined", "large_payload")]
        reports.append(report)
    return reports


class MicrobenchTests(unittest.TestCase):
    binaries = ("bench-rafter", "bench-raft-rs", "bench-openraft")

    def test_all_engines_require_the_same_workload_and_completion(self):
        reports = comparison_reports()
        validate_reports(reports, self.binaries, mode="full", require_contract=True)
        for field, value in (("proposals", 99), ("payload_bytes", 1024), ("max_in_flight", 2)):
            changed = copy.deepcopy(reports)
            changed[1]["workloads"][0][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "differ between engines"):
                validate_reports(changed, self.binaries, mode="full", require_contract=True)
        changed = copy.deepcopy(reports)
        changed[2]["commit_latency_definition"] = "leader commit without apply"
        with self.assertRaisesRegex(ValueError, "differ between engines"):
            validate_reports(changed, self.binaries, mode="full", require_contract=True)

    def test_process_identity_workload_coverage_and_contract_are_bound(self):
        for mutation in (
            lambda rows: rows[1].update(library="rafter"),
            lambda rows: rows[1]["workloads"].pop(),
            lambda rows: rows[2].pop("comparison_contract"),
            lambda rows: rows[2].update(comparison_contract="leader-only"),
            lambda rows: rows[0]["workloads"].append(copy.deepcopy(rows[0]["workloads"][0])),
        ):
            reports = comparison_reports()
            mutation(reports)
            with self.assertRaises(ValueError):
                validate_reports(reports, self.binaries, mode="full", require_contract=True)

    def test_changed_burst_contract_cannot_be_pooled_across_repetitions(self):
        original = {"run": 1, "results": comparison_reports()}
        changed = copy.deepcopy(original)
        changed["results"][0]["comparison_contract"] = "leader-only"
        with self.assertRaisesRegex(ValueError, "burst completion contract changed"):
            summarize([original, changed])

    def test_contract_is_retained_in_aggregate(self):
        rows = summarize([{"run": 1, "results": comparison_reports()}])
        self.assertTrue(all(row["comparison_contract"] == COMPARISON_CONTRACT for row in rows))

    def test_actual_report_versions_must_match_all_three_pins(self):
        reports = comparison_reports()
        pins = {"rafter": {"rev": "a" * 40}, "raft-rs": {"version": "0.7.0"},
                "openraft": {"version": "0.9.24"}}
        for report, version in zip(reports, ("a" * 40, "0.7.0 (prost-codec)", "0.9.24 (storage-v2)")):
            report["version"] = version
        validate_reports(reports, self.binaries, mode="full", pins=pins)
        reports[1]["version"] = "0.6.0 (prost-codec)"
        with self.assertRaisesRegex(ValueError, "version does not match pin"):
            validate_reports(reports, self.binaries, mode="full", pins=pins)

    def test_aggregates_medians_and_retains_range(self):
        row = summarize([sample(20), sample(10), sample(90)])[0]
        self.assertEqual(row["proposals_per_s"], {"min": 10, "median": 20, "max": 90})
        self.assertEqual(row["runs"], 3)

    def test_changed_workload_or_configuration_is_rejected(self):
        for field, value in (("name", "other"), ("payload_bytes", 1024), ("proposals_per_s", float("nan"))):
            changed = copy.deepcopy(sample(10))
            changed["results"][0]["workloads"][0][field] = value
            with self.assertRaises(ValueError):
                summarize([sample(10), changed])

    def test_failed_build_retains_identity_and_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / "microbench").mkdir()
            (root / "microbench/UPSTREAM.json").write_text("{}")
            (root / "implementations.lock.json").write_text(json.dumps({"rafter": {"rev": "a" * 40}}))
            build_environment = {}
            def fail(command, **kwargs):
                build_environment.update(kwargs["env"])
                kwargs["stdout"].write("compiler failed")
                raise subprocess.CalledProcessError(1, command)
            out = root / "result"
            with patch("benchctl.microbench.ROOT", root), patch("benchctl.microbench.check_resolution"), \
                 patch("benchctl.microbench.source_digest", return_value="code"), patch("benchctl.microbench.host_info", return_value={}), \
                 patch("benchctl.microbench.capture", return_value={}), patch("benchctl.microbench.subprocess.run", side_effect=fail):
                with self.assertRaises(subprocess.CalledProcessError):
                    run_microbench("full", 1, out)
            self.assertIn("compiler failed", (out / "build.log").read_text())
            self.assertEqual(json.loads((out / "provenance.json").read_text())["rafter"]["rev"], "a" * 40)
            self.assertEqual(build_environment["RAFTER_BENCH_REV"], "a" * 40)
            self.assertTrue((out / "failure.json").exists())
            self.assertTrue((out / "SHA256SUMS.json").exists())
            self.assertFalse((out / "report.html").exists())
