import json
from pathlib import Path
import tempfile
import unittest

from benchctl.combined_profile import record_qualification
from benchctl.stall_trace import event_filters


class CombinedProfileTests(unittest.TestCase):
    def test_qualification_counts_every_repetition_and_excludes_diagnostics(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            plan = []
            for label, rate, rep, unsent, diag in (
                ("pass", 3000, 1, 0, False),
                ("pass-diag", 3000, 1, 19, True),
                ("high-pass", 5000, 1, 0, False),
                ("high-fail", 5000, 2, 1, False),
                ("invalid", 8000, 1, 0, False),
            ):
                plan.append({"name": label, "arm": "snapshots-off", "repetition": rep,
                             "options": {"rate": rate, "diagnostics": diag}})
                case = root / label
                case.mkdir()
                (case / "measurement.json").write_text(json.dumps({
                    "successful_ops_per_second": rate, "not_issued": unsent,
                    "errors": 0, "unknown": 0, "success_latency": {"p99_ms": 20, "p999_ms": 50},
                }))
            record_qualification(root, plan, [{"case": "invalid", "error": "wrong runtime policy"}])
            result = json.loads((root / "service-qualification.json").read_text())
            self.assertEqual(len(result["repetitions"]), 4)
            self.assertEqual(result["highest_tested_qualifying_rate"], {"snapshots-off": 3000})
            self.assertEqual([r["passes"] for r in result["rates"]], [1, 1, 0])

    def test_kernel_trace_filters_storage_fd_with_replica_thread_ids(self):
        filters = event_filters({
            1: {"threads": [11, 12], "files": {7: "application.wal"}},
            2: {"threads": [21, 22], "files": {9: "raft/hard-state"}},
        }, [(8, 0), (8, 1)])
        self.assertEqual(filters["block/block_rq_issue"], "dev == 8388608 || dev == 8388609")
        self.assertIn("prev_pid == 11", filters["sched/sched_switch"])
        self.assertIn("((common_pid == 11 || common_pid == 12) && (fd == 7))",
                      filters["syscalls/sys_enter_write"])
        self.assertIn("((common_pid == 21 || common_pid == 22) && (fd == 9))",
                      filters["syscalls/sys_enter_fdatasync"])
