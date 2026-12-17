"""Negative tests for release-gate evidence. All fixtures live in temporary directories."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from verify_acceptance import ALL_DWS_TABLES, check_2pc, check_chain, check_recovery


class EvidenceTests(unittest.TestCase):
    def test_visible_requires_precommit_on_every_table(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "transactions.log"
            header = "Label\tTransactionStatus\tLoadJobSourceType\tPreCommitTime\tCommitTime\tPublishTime\n"
            rows = [f"test_{t}_0\tVISIBLE\tBACKEND_STREAMING\t1\t2\t3\n" for t in ALL_DWS_TABLES]
            path.write_text(header + "".join(rows), encoding="utf-8")
            check_2pc(path)
            rows[-1] = rows[-1].replace("\t1\t", "\tNULL\t")
            path.write_text(header + "".join(rows), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Missing 2PC"):
                check_2pc(path)

    def test_checkpoint_and_execution_attempt_must_advance(self):
        before = {i: dict(jid=str(i), host=f"flink-taskmanager{2 if i < 8 else 1}",
                          attempt=0, ck=10) for i in range(18)}
        after = {i: dict(v, attempt=int(i < 8), ck=11, started=12, trigger=14) for i, v in before.items()}
        self.assertEqual(len(check_recovery(before, after, 10, 8)), 18)
        for change in (dict(ck=10), dict(attempt=0), dict(trigger=11), dict(jid="other")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_recovery(before, {**after, 1: dict(after[1], **change)}, 10, 8)

    def test_out_of_order_or_stale_gate_is_rejected(self):
        with TemporaryDirectory() as tmp:
            def run(name, smoke, benchmark, chaos):
                path = Path(tmp) / f"evidence_{name}"
                path.mkdir()
                summary = "Target Date: `2026-12-17`\n"
                log = ""
                for step, status in zip(("smoke", "benchmark", "chaos"), (smoke, benchmark, chaos)):
                    summary += f"| {step} | {status} |\n"
                    if status == "PASS":
                        log += f"[STEP] {step} STARTED (run_id={name})\n[STEP] {step} PASS (1s)\n"
                (path / "cloud-test.log").write_text(log, encoding="utf-8")
                return path, summary, 0

            a = run("a", "PASS", "FAIL", "PENDING")
            b = run("b", "SKIPPED", "PASS", "PASS")
            c = run("c", "FAIL", "PENDING", "PENDING")
            self.assertEqual(list(check_chain([a, b], "2026-12-17")), ["smoke", "benchmark", "chaos"])
            for chain in ([b], [b, a], [a, b, c], [a, c, b]):
                with self.assertRaises(ValueError):
                    check_chain(chain, "2026-12-17")
