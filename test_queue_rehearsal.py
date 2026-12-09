import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from rehearsal import Queue

ROOT = Path(__file__).resolve().parent


class QueueCliTest(unittest.TestCase):
    def run_cli(self, fixture, *flags):
        run = subprocess.run([sys.executable, ROOT / "queue_rehearsal.py", fixture, *flags],
                             capture_output=True, text=True, check=False)
        return run, json.loads(run.stdout) if run.stdout else None

    def custom(self, events, attempts=2):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "custom.json"
            path.write_text(json.dumps({"max_attempts": attempts, "events": events}))
            return self.run_cli(path)

    def test_crash_duplicate_effect_and_dead_letter(self):
        run, report = self.run_cli(ROOT / "fixtures/crash-retry.json", "--fail-on-dead-letter")
        self.assertEqual(run.returncode, 1, run.stderr)
        self.assertEqual(report["invariants"], "pass")
        self.assertEqual(report["jobs"]["receipt"]["state"], "succeeded")
        self.assertEqual(report["jobs"]["receipt"]["attempts"], 2)
        self.assertEqual(report["jobs"]["receipt"]["receipt"]["applied_on_attempt"], 1)
        self.assertEqual(report["jobs"]["broken"]["state"], "dead_letter")
        self.assertEqual(report["jobs"]["broken"]["attempts"], 2)
        self.assertIsNone(report["jobs"]["broken"]["receipt"])
        trace = report["trace"]
        self.assertEqual([r["event"] for r in trace if r["key"] == "receipt"],
                         ["submitted", "duplicate_submit", "claimed", "effect_applied",
                          "lease_expired", "stale_lease_rejected", "claimed", "effect_reused", "acknowledged"])
        effected = [r["receipt"] for r in trace if r["event"] in {"effect_applied", "effect_reused"}]
        self.assertEqual(len(set(effected)), 1)

    def test_output_is_deterministic(self):
        fixture = ROOT / "fixtures/crash-retry.json"
        first, _ = self.run_cli(fixture)
        second, _ = self.run_cli(fixture)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(first.stdout, second.stdout)

    def test_stale_token_cannot_ack_or_apply(self):
        run, report = self.custom([
            {"at": 0, "op": "submit", "key": "a", "payload": {}},
            {"at": 0, "op": "claim", "key": "a", "lease": 1},
            {"at": 1, "op": "claim", "key": "a", "lease": 3},
            {"at": 2, "op": "effect", "key": "a", "token": "a@1"},
            {"at": 2, "op": "ack", "key": "a", "token": "a@1"},
            {"at": 2, "op": "ack", "key": "a", "token": "a@2"}
        ])
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(report["jobs"]["a"]["state"], "leased")
        self.assertIsNone(report["jobs"]["a"]["receipt"])
        self.assertEqual([r["event"] for r in report["trace"][-3:]],
                         ["stale_lease_rejected", "stale_lease_rejected", "ack_without_receipt_rejected"])

    def test_conflicting_payload_fails_input_validation(self):
        run, report = self.custom([{"at": 0, "op": "submit", "key": "a", "payload": {"n": 1}},
                                   {"at": 0, "op": "submit", "key": "a", "payload": {"n": 2}}])
        self.assertEqual(run.returncode, 2)
        self.assertIsNone(report)
        self.assertIn("event 2: conflicting payload", run.stderr)

    def test_out_of_order_and_bad_lease_rejected(self):
        base = {"at": 2, "op": "submit", "key": "x", "payload": {}}
        for at, lease, error in [(1, 1, "timestamps"), (3, 0, "lease must"), (3, True, "lease must")]:
            with self.subTest(at=at, lease=lease):
                run, report = self.custom([base, {"at": at, "op": "claim", "key": "x", "lease": lease}])
                self.assertEqual(run.returncode, 2)
                self.assertIsNone(report)
                self.assertIn(error, run.stderr)

    def test_corrupted_synthetic_effect_count_fails_audit(self):
        queue = Queue(2)
        queue.process({"at": 0, "op": "submit", "key": "a", "payload": {}})
        queue.effect_count["a"] = 2
        with self.assertRaisesRegex(RuntimeError, "effect applied more than once"):
            queue.audit()


if __name__ == "__main__":
    unittest.main()
