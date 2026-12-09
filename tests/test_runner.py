import unittest
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace

from benchctl.runner import qualification_timeout_seconds
from benchctl.cli import validate_adapter_options
from benchctl.cluster import DEFAULT_APPLICATION_CHECKPOINT_BYTES, DEFAULT_WAL_RECLAMATION_BYTES
from benchctl.results import _adapter_settings


class RunnerTests(unittest.TestCase):
    def test_effective_settings_preserve_native_differences_and_reject_voter_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            settings = {"schema": 1, "max_inflight_appends": None, "proposal_batch_entries": None}
            statuses = {str(node): {"info": {"adapter_settings": dict(settings)}} for node in (1, 2, 3)}
            (case / "before.json").write_text(json.dumps(statuses))
            self.assertEqual(_adapter_settings(case), (settings, []))
            statuses["2"]["info"]["adapter_settings"]["max_inflight_appends"] = 8
            (case / "before.json").write_text(json.dumps(statuses))
            observed, errors = _adapter_settings(case)
            self.assertIsNone(observed)
            self.assertTrue(errors)
            (case / "before.json").write_text(json.dumps({str(i): {"info": {}} for i in (1, 2, 3)}))
            self.assertEqual(_adapter_settings(case), (None, []))

    def options(self, **overrides):
        return SimpleNamespace(**{
            "pipelined_durability": False, "max_speculative_proposals": 1,
            "peer_batch_size": 1, "ordered_apply": False, "max_inflight_appends": 8,
            "application_checkpoint_bytes": DEFAULT_APPLICATION_CHECKPOINT_BYTES,
            "wal_reclamation_bytes": DEFAULT_WAL_RECLAMATION_BYTES,
            **overrides,
        })

    def test_baseline_options_apply_to_all_engines(self):
        validate_adapter_options(["rafter", "raft-rs", "openraft"], self.options())

    def test_unsupported_controls_are_rejected_before_startup(self):
        for changes in (
            {"pipelined_durability": True}, {"max_speculative_proposals": 2},
            {"peer_batch_size": 32}, {"ordered_apply": True},
            {"max_inflight_appends": 16}, {"application_checkpoint_bytes": 1},
            {"wal_reclamation_bytes": 1},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate_adapter_options(["rafter", "raft-rs", "openraft"], self.options(**changes))

    def test_message_engine_controls_remain_supported(self):
        validate_adapter_options(["rafter", "raft-rs"],
                                 self.options(ordered_apply=True, max_inflight_appends=16))
        validate_adapter_options(["rafter"], self.options(peer_batch_size=32,
                                                         application_checkpoint_bytes=1))

    def test_tiny_interval_snapshot_smoke_has_a_functional_qualification_deadline(self):
        options = SimpleNamespace(smoke=True, snapshot_interval_entries=8)
        self.assertEqual(qualification_timeout_seconds(options), 15)

    def test_timing_and_non_snapshot_smokes_keep_the_original_deadline(self):
        self.assertEqual(
            qualification_timeout_seconds(
                SimpleNamespace(smoke=False, snapshot_interval_entries=8)
            ),
            5,
        )
        self.assertEqual(
            qualification_timeout_seconds(
                SimpleNamespace(smoke=True, snapshot_interval_entries=0)
            ),
            5,
        )


if __name__ == "__main__":
    unittest.main()
