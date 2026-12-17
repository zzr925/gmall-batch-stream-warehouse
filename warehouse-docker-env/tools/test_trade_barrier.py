"""The date-advancing order must not outrun either trade consumer."""

import unittest
from unittest.mock import patch

from load_generator import committed_trade_offsets, wait_trade_windows


class TradeBarrierTests(unittest.TestCase):
    def test_both_groups_need_all_four_partitions_and_matching_ends(self):
        rows = [f"{name} dwd_trade_order_detail {p} 10 10 0" for name in ("p", "s") for p in range(4)]
        for last, expected in ((rows[-1], True), ("", False), ("s dwd_trade_order_detail 3 9 10 1", False),
                               ("s dwd_trade_order_detail 3 11 11 0", False)):
            with self.subTest(last=last), patch("load_generator.subprocess.check_output",
                                                return_value="\n".join(rows[:-1] + [last])):
                self.assertEqual(bool(committed_trade_offsets(["p", "s"])), expected)

    @patch("load_generator.time.sleep")
    @patch("load_generator.committed_trade_offsets")
    @patch("load_generator.trade_windows")
    def test_replayed_upserts_can_exceed_unique_details(self, windows, offsets, sleep):
        before = {"p": ("job1", 0, 0, 0), "s": ("job2", 0, 0, 0)}
        caught_up = {"p": ("job1", 1, 281, 0), "s": ("job2", 1, 281, 0)}
        windows.side_effect = [{**caught_up, "s": ("job2", 1, 126, 0)}, caught_up, caught_up]
        offsets.side_effect = [None, dict.fromkeys(range(4), 20)]
        wait_trade_windows(before, 127)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(offsets.call_count, 2)

    def test_late_drop_or_replaced_job_stops_flush(self):
        for stats in (("job1", 1, 127, 1), ("job2", 0, 127, 0)):
            with self.subTest(stats=stats), patch("load_generator.trade_windows", return_value={"p": stats}):
                with self.assertRaises(RuntimeError):
                    wait_trade_windows({"p": ("job1", 0, 0, 0)}, 127)
