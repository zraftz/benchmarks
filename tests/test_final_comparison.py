"""Plan and reporting gates for the final comparison; no benchmark timings here."""
from collections import defaultdict
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from benchctl.final_comparison import (
    ARMS, RATES, comparison_plan, main, plan_receipt, profile_activity, summarize, write_reports,
)


def measurement(root, case, *, rate=None, p99=10.0, p999=30.0, unsent=0, errors=0, unknown=0):
    directory = root / case["name"]
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "measurement.json").write_text(json.dumps({
        "successful_ops_per_second": rate if rate is not None else case["options"]["rate"],
        "success_latency": {"p99_ms": p99, "p999_ms": p999},
        "not_issued": unsent, "errors": errors, "unknown": unknown,
    }))


class FinalComparisonPlanTests(unittest.TestCase):
    def test_complete_four_arm_rotation_at_every_offered_rate(self):
        plan = comparison_plan()
        timings = [case for case in plan if case["phase"] == "retained-log"]
        self.assertEqual(len(timings), 96)
        positions = defaultdict(list)
        for case in timings:
            positions[case["arm"], case["options"]["rate"]].append(case["arm_position"])
        self.assertEqual(len(positions), len(ARMS) * len(RATES))
        for observed in positions.values():
            self.assertEqual(sorted(observed), [1, 2, 3, 4])
        self.assertEqual(len({case["name"] for case in plan}), len(plan))
        self.assertEqual([case["ordinal"] for case in plan], list(range(1, len(plan) + 1)))

    def test_frozen_profile_only_applies_to_rafter(self):
        for case in comparison_plan():
            options = case["options"]
            self.assertEqual((options["payload"], options["concurrency"], options["keyspace"]), (512, 64, 10000))
            self.assertEqual(options["openraft_async_flush"], case["arm"] == "openraft-async")
            if case["implementation"] == "rafter":
                self.assertEqual(options["peer_batch_size"], 4)
                self.assertEqual(options["max_inflight_appends"], 8)
                self.assertEqual(options["max_inflight_bytes"], 4 * 1024 ** 2)
                self.assertEqual(options["proposal_batch_wait_us"], 0)
                for flag in ("ordered_apply", "peer_message_stream", "combine_peer_proposals"):
                    self.assertTrue(options[flag])
            else:
                for flag in ("ordered_apply", "peer_message_stream", "combine_peer_proposals"):
                    self.assertFalse(options[flag])
                self.assertNotIn("max_inflight_bytes", options)
            self.assertFalse(options.get("staged_raft_snapshot", False))
            self.assertFalse(options.get("serialize_bulk_preparation", False))

    def test_maintenance_is_separate_and_uses_predeclared_thresholds(self):
        plan = comparison_plan()
        maintenance = [case for case in plan if case["phase"] == "maintenance"]
        self.assertEqual(len(maintenance), 6)
        self.assertEqual({case["arm"] for case in maintenance}, {"rafter-maintenance"})
        for case in plan:
            options = case["options"]
            if case["phase"] != "maintenance":
                self.assertEqual(options["snapshot_interval_entries"], 0)
                self.assertFalse(options.get("background_checkpoint", False))
                continue
            rate = options["rate"]
            interval, mib = (34_000, 24) if rate == 3000 else (45_500, 32)
            self.assertEqual(options["snapshot_interval_entries"], interval)
            self.assertEqual(options["application_checkpoint_bytes"], mib * 1024 ** 2)
            self.assertEqual(options["wal_reclamation_bytes"], mib * 1024 ** 2)
            self.assertEqual(options["wal_retirement_budget_bytes"], 512 * 1024 ** 2)
            self.assertTrue(options["background_checkpoint"])

    def test_diagnostics_do_not_pollute_timing_windows(self):
        receipt = plan_receipt()
        self.assertEqual(receipt["windows"]["cases"], 106)
        self.assertEqual(receipt["windows"]["timing_cases"], 102)
        self.assertEqual(receipt["windows"]["diagnostic_cases"], 4)
        self.assertEqual(receipt["windows"]["declared_load_window_seconds"], 4600)
        for case in receipt["cases"]:
            options = case["options"]
            if case["measurement_mode"] == "diagnostic":
                self.assertEqual((options["rate"], options["duration"]), (1000, 45))
                self.assertEqual(options["trace_durability_spans"], case["implementation"] == "rafter")
            else:
                self.assertFalse(options.get("trace_durability_spans", False))
                self.assertFalse(options.get("trace_client_queue", False))
                self.assertEqual(options["duration"], 60 if options["rate"] == 0 else 32)

    def test_plan_only_cli_creates_no_output_or_data(self):
        with tempfile.TemporaryDirectory() as temp:
            output, data = Path(temp) / "output", Path(temp) / "data"
            result = subprocess.run([
                sys.executable, "-m", "benchctl.final_comparison", "--plan-only",
                "--output", str(output), "--data-root", str(data),
            ], capture_output=True, text=True, check=True)
            self.assertEqual(json.loads(result.stdout)["windows"]["cases"], 106)
            self.assertFalse(output.exists())
            self.assertFalse(data.exists())


class FinalComparisonReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.plan = comparison_plan()

    def test_one_unsent_repetition_fails_group_despite_good_medians(self):
        selected = [case for case in self.plan if case["phase"] == "maintenance"]
        for case in selected:
            measurement(self.root, case, unsent=9 if case["options"]["rate"] == 3000 and case["repetition"] == 2 else 0)
        report = summarize(self.root, selected, [])
        group = next(g for g in report["groups"] if g["offered_per_second"] == 3000)
        self.assertEqual(group["service_passes"], 2)
        self.assertEqual(group["median_unsent"], 0)
        self.assertFalse(group["all_repetitions_qualify"])
        self.assertEqual(group["expected_repetitions"], 3)
        self.assertEqual(report["highest_tested_qualifying_rate"]["maintenance"]["rafter-maintenance"], 4000)

    def test_saturation_and_diagnostics_are_never_capacity_candidates(self):
        selected = [case for case in self.plan if case["arm"] == "rafter-wal"]
        for case in selected:
            # Saturation and diagnostics look outstanding; fixed rates all fail.
            special = case["measurement_mode"] == "diagnostic" or case["options"]["rate"] == 0
            measurement(self.root, case, rate=1_000_000 if special else case["options"]["rate"],
                        p99=0.1 if special else 21)
        report = summarize(self.root, selected, [])
        self.assertIsNone(report["highest_tested_qualifying_rate"]["retained-log"]["rafter-wal"])
        saturation = next(g for g in report["groups"] if g["offered_per_second"] == 0)
        self.assertIsNone(saturation["service_passes"])
        self.assertIsNone(saturation["all_repetitions_qualify"])
        self.assertEqual(saturation["median_writes_per_second"], 1_000_000)
        self.assertEqual(len(report["diagnostic_repetitions"]), 1)
        self.assertIsNone(report["diagnostic_repetitions"][0]["qualifies"])
        group = next(g for g in report["groups"] if g["offered_per_second"] == 1000)
        self.assertEqual(group["median_p99_ms"], 21)
        self.assertEqual(group["expected_repetitions"], 4)

    def test_missing_or_invalid_evidence_cannot_form_a_survivor_median(self):
        selected = [case for case in self.plan if case["phase"] == "retained-log"
                    and case["arm"] == "openraft-async" and case["options"]["rate"] == 1000]
        for case in selected[:3]:
            measurement(self.root, case)
        report = summarize(self.root, selected, [])
        group = report["groups"][0]
        self.assertEqual(group["evidence_passes"], 3)
        self.assertEqual(group["expected_repetitions"], 4)
        self.assertIsNone(group["median_writes_per_second"])
        self.assertFalse(group["aggregate_eligible"])
        measurement(self.root, selected[3])
        report = summarize(self.root, selected, [{"case": selected[1]["name"], "error": "hash mismatch"}])
        self.assertIsNone(report["groups"][0]["median_p99_ms"])
        self.assertFalse(report["groups"][0]["all_repetitions_qualify"])

    def test_all_service_conditions_and_inclusive_thresholds(self):
        case = next(case for case in self.plan if case["arm"] == "rafter-wal" and case["options"]["rate"] == 1000)
        measurement(self.root, case, rate=990, p99=20, p999=50)
        self.assertTrue(summarize(self.root, [case], [])["repetitions"][0]["qualifies"])
        for changes in ({"rate": 989.99}, {"p99": 20.01}, {"p999": 50.01},
                        {"unsent": 1}, {"errors": 1}, {"unknown": 1}):
            with self.subTest(changes=changes):
                measurement(self.root, case, **changes)
                self.assertFalse(summarize(self.root, [case], [])["repetitions"][0]["qualifies"])

    def test_corrupt_measurement_is_a_visible_failure(self):
        case = self.plan[0]
        measurement(self.root, case, p99="not a number")
        report = summarize(self.root, [case], [])
        self.assertFalse(report["repetitions"][0]["evidence_passed"])
        self.assertIn("measurement_error", report["repetitions"][0])
        self.assertIsNone(report["groups"][0]["median_p99_ms"])
        write_reports(self.root, report)
        self.assertIn("FAIL", (self.root / "final-comparison.md").read_text())

    def test_reports_can_be_regenerated_without_mutating_case_evidence(self):
        case = self.plan[0]
        measurement(self.root, case)
        evidence = self.root / case["name"] / "measurement.json"
        original = evidence.read_bytes()
        report = summarize(self.root, [case], [])
        write_reports(self.root, report)
        write_reports(self.root, report)
        self.assertEqual(evidence.read_bytes(), original)
        self.assertEqual(json.loads((self.root / "final-comparison.json").read_text()), report)
        self.assertIn("Every timing repetition", (self.root / "final-comparison.md").read_text())
        self.assertIn("not three physical hosts", (self.root / "final-comparison.html").read_text())


class FinalComparisonActivityTests(unittest.TestCase):
    def test_missing_maintenance_is_not_accepted_as_an_exercised_profile(self):
        case = next(case for case in comparison_plan() if case["phase"] == "maintenance")
        options = case["options"]
        settings = {key: options[key] for key in (
            "max_inflight_appends", "max_inflight_bytes", "proposal_batch_wait_us",
            "combine_peer_proposals", "staged_raft_snapshot", "serialize_bulk_preparation")}
        info = {"adapter_settings": settings, "leader": True,
                "ordered_apply": True, "peer_message_stream": True, "combine_peer_proposals": True,
                "engine": {"ready_combination": {"batches": 0},
                           "wal_retirement": {"completed": 0, "failures": 0, "pending_bytes": 0}},
                "peer_batch_sizes": {"1": 0, "2": 0}, "snapshot_compaction": {"completed": 0},
                "application": {"checkpoint_worker": {"published": 0, "abandoned": 0}}}
        before = {"1": {"info": info}}
        after = deepcopy(before)
        later = after["1"]["info"]
        later["engine"]["ready_combination"]["batches"] = 2
        later["peer_batch_sizes"]["2"] = 2
        later["snapshot_compaction"]["completed"] = 1
        later["application"]["checkpoint_worker"]["published"] = 1
        receipt = {"reuse_published_snapshot": True, "peer_group_commit": True,
                   "ordered_apply": True, "rafter_hard_state_backend": "wal"}
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for name, value in (("before.json", before), ("after-measurement-status.json", after),
                                ("snapshot-after-scenario.json", after)):
                (directory / name).write_text(json.dumps(value))
            with self.assertRaisesRegex(RuntimeError, "every required maintenance stage"):
                profile_activity(directory, case, receipt)
            later["engine"]["wal_retirement"]["completed"] = 1
            (directory / "snapshot-after-scenario.json").write_text(json.dumps(after))
            activity = profile_activity(directory, case, receipt)
            self.assertEqual(activity["maintenance"]["1"]["wal_retirements"], 1)


class FinalComparisonExecutionTests(unittest.TestCase):
    def test_one_build_all_cases_attempted_and_service_failure_does_not_abort(self):
        cases = comparison_plan()[:2]
        for evidence_failure in (False, True):
            with self.subTest(evidence_failure=evidence_failure), tempfile.TemporaryDirectory() as temp:
                output, data = Path(temp) / "output", Path(temp) / "data"
                attempted = []

                def run(_implementation, directory, data_path, _options, **_kwargs):
                    case = next(case for case in cases if case["name"] == directory.name)
                    attempted.append(case["name"])
                    data_path.mkdir(parents=True)
                    measurement(output, case, unsent=1 if len(attempted) == 1 else 0)

                verdicts = ([{"status": "failed", "error": "test evidence failure"}, {"status": "passed"}]
                            if evidence_failure else [{"status": "passed"}] * 2)
                with patch("sys.argv", ["final-comparison", "--output", str(output), "--data-root", str(data)]), \
                     patch("benchctl.final_comparison.plan_receipt", return_value={"cases": cases}), \
                     patch("benchctl.build.build") as build, \
                     patch("benchctl.paired.archive_build", return_value={}), \
                     patch("benchctl.runner.run_case", side_effect=run), \
                     patch("benchctl.evidence.verify", side_effect=verdicts), \
                     patch("benchctl.final_comparison.profile_activity", return_value={"status": "passed"}), \
                     patch("builtins.print"):
                    if evidence_failure:
                        with self.assertRaises(SystemExit):
                            main()
                    else:
                        main()
                    build.assert_called_once_with("wal", peer_group_commit=True, ordered_apply=True,
                                                  reuse_published_snapshot=True)
                self.assertEqual(attempted, [case["name"] for case in cases])
                progress = json.loads((output / "progress.json").read_text())
                self.assertEqual(progress["completed"], attempted)
                completion = json.loads((output / "completion.json").read_text())
                self.assertTrue(completion["plan_exhausted"])
                self.assertEqual(len(completion["failures"]), int(evidence_failure))
                report = json.loads((output / "final-comparison.json").read_text())
                self.assertFalse(report["repetitions"][0]["qualifies"])
                self.assertTrue(report["repetitions"][1]["qualifies"])


if __name__ == "__main__":
    unittest.main()
