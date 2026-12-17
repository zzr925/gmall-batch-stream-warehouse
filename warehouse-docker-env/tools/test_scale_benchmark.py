import copy
import hashlib
import io
from pathlib import Path
import random
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from load_generator import DEFAULT_PROVINCES, DEFAULT_SKUS, generate_day_sessions
from scale_archive_audit import classify, compare, scan
from scale_audit import check, check_channels, offline_channels
from scale_benchmark import ALL_DWS_TABLES, CART, PROVINCE, SKU, committed, ready
from scale_evidence import unpack
from scale_report import check_breakdown, check_ods
from scale_sku_audit import check_loads, check_windows


class ScaleTests(unittest.TestCase):
    def test_split_requires_visible_transactions_and_exact_window_amounts(self):
        rows = [dict(TxnId=i, Label=f"load_{SKU}_{i}", Status="Success", NumberTotalRows=n,
                     NumberLoadedRows=n, NumberFilteredRows=0, NumberUnselectedRows=0)
                for i, n in [(1, 2), (2, 1)]]
        tx = [dict(TransactionId=r["TxnId"], Label=r["Label"], TransactionStatus="VISIBLE",
                   LoadJobSourceType="BACKEND_STREAMING", PublishTime=f"2026-12-17 18:50:2{i}")
              for i, r in enumerate(rows)]
        check_loads(rows, tx, 2, 3, 1800000000)
        for bad, first, last, end in ((tx, 1, 3, 1800000000), (tx, 2, 4, 1800000000),
                                      (tx, 2, 3, 1), (tx[:1], 2, 3, 1800000000),
                                      ([tx[0], dict(tx[1], TransactionStatus="ABORTED")], 2, 3, 1800000000)):
            with self.assertRaises(RuntimeError):
                check_loads(rows, bad, first, last, end)
        truth = dict(order_detail_count=4, total_gmv="6.00")
        windows = [(0, 2, 2, "3.00", "3.00"), (0, 3, 1, "1.00", "1.00"), (10, 1, 1, "2.00", "2.00")]
        self.assertEqual(check_windows(windows, truth), 3)
        for bad in (windows[:2], windows + windows[:1], [(1, 2, 2, "3.00", "3.00")] + windows[1:],
                    [(0, 2, 2, "3.00", "2.99"), (0, 3, 1, "1.00", "1.01"), windows[2]]):
            with self.assertRaises(RuntimeError):
                check_windows(bad, truth)

    @patch("scale_audit.subprocess.check_output")
    def test_offline_channel_totals_cannot_mask_wrong_allocation(self, query):
        query.return_value = "web\t2\t4\t10\napp\t3\t5\t20\n"
        truth = dict(channel={"web": dict(uv_count=2, sv_count=4, pv_count=10),
                              "app": dict(uv_count=3, sv_count=5, pv_count=20)})
        channels = offline_channels("2026-12-25")
        check_channels(channels, truth)
        self.assertIn("SUM(page_count_1d)", query.call_args.args[0][-1])
        self.assertIn("dt='2026-12-25'", query.call_args.args[0][-1])
        channels["app"][2] -= 1
        channels["web"][2] += 1
        with self.assertRaises(RuntimeError):
            check_channels(channels, truth)
        query.return_value += "app\t3\t5\t20\n"
        with self.assertRaisesRegex(RuntimeError, "Repeated"):
            offline_channels("2026-12-25")

    def test_read_committed_boundary_and_date(self):
        day = "2026-12-25"
        lines = [b'Offset:2\t{"table":"order_info","data":{"create_time":"2026-12-25 00:01:00"}}',
                 b'Offset:4\t{"table":"_boundary","type":"archive-boundary"}',
                 b'Offset:5\t{"table":"_boundary","type":"archive-boundary"}']
        self.assertEqual(scan(lines, "topic_db", 5, day), {"selected": 1, "other_table": 1})
        for bad in (lines[:1], lines[:1] * 2, lines[:1] + lines[2:]):
            with self.assertRaises(RuntimeError):
                scan(bad, "topic_db", 5, day)
        self.assertEqual(classify("topic_log", {"ts": 16 * 3600000}, "1970-01-02"), "selected")
        self.assertEqual(classify("topic_db", {"table": "cart_info", "data": {
            "create_time": day, "operate_time": "2026-12-26"}}, day), "other_day")

    def test_zeta_difference_must_be_explained(self):
        counts = dict(topic_log=dict(selected=9, other_day=1),
                      topic_db=dict(selected=9, other_day=1, other_table=2))
        log = "Total Read Count : 10\nTotal Write Count : 9\nTotal Failed Count : 1\n" \
              "Total Read Count : 12\nTotal Write Count : 9\nTotal Failed Count : 3\n"
        compare(log, counts)
        for bad in (log.replace(": 9", ": 8"), log.replace(": 3", ": 4"), log.replace(": 12", ": 11")):
            with self.assertRaises(RuntimeError):
                compare(bad, counts)

    def test_ods_and_reconciliation_breakdown(self):
        truth = dict(order_count=2, order_detail_count=3, total_gmv="19.21", home_uv=12, good_detail_uv=4,
                     province={"1": dict(order_count=2, order_amount="19.21")},
                     channel={"web": dict(uv_count=12, sv_count=13, pv_count=40)})
        ods = "orders\t2\t19.21\ndetails\t3\t19.21\npages\t40\n"
        check_ods(ods, truth)
        for bad in (ods.replace("19.21", "19.20"), ods.replace("40", "39"), ods + "pages\t40\n"):
            with self.assertRaises(RuntimeError):
                check_ods(bad, truth)
        report = """| Order Count | 2 | 2 | 0.0000% |
| Total GMV | 19.21 | 19.21 | 0.0000% |
| Home UV | 12 | 12 | 0.0000% |
| Good Detail UV | 4 | 4 | 0.0000% |
## 2. Province Breakdown
| Province ID |
| :--- |
| 1 | name | 2 | 2 | 19.21 | 19.21 | 0.00% |
## 3. Channel Traffic Breakdown
| Channel |
| :--- |
| web | 12 | 12 | 13 | 13 |
## 4. All Doris DWS Row Counts
"""
        check_breakdown(report, truth)
        for bad in (report.replace("13 | 13", "12 | 13"), report.replace("19.21 | 0.00%", "19.20 | 0.00%"),
                    report.replace("web", "app")):
            with self.assertRaises(RuntimeError):
                check_breakdown(bad, truth)

    def test_streaming_preserves_seed_and_truth(self):
        def generate(emit=None):
            return generate_day_sessions("2026-12-19", 1000, [1, 2, 3], DEFAULT_SKUS,
                                         DEFAULT_PROVINCES, random.Random(100), "ordered", 2, emit)
        collected = []
        original, truth = generate()
        self.assertEqual(generate(collected.append), ([], truth))
        self.assertEqual(original, collected)
        self.assertEqual(sum("page" in ev for ev in collected), 1000)

    def setUp(self):
        self.truth = dict(order_detail_count=17, cart_row_count=10, channel={"web": {"pv_count": 40}})
        self.before = {n: dict(seen=50, late=5, attempts=[1]) for n in ALL_DWS_TABLES}
        self.snapshot = copy.deepcopy(self.before)
        for name, window in self.snapshot.items():
            window["seen"] += 17 if name in (PROVINCE, SKU) else 10 if name == CART else 40
            window.update(current=dict.fromkeys("0123", 9), committed=dict.fromkeys("0123", 10),
                          cp={"trigger_ms": 1001})

    def test_all_inputs_and_separate_marker(self):
        self.assertTrue(ready(self.before, self.snapshot, self.truth))
        for name in ALL_DWS_TABLES:
            current = copy.deepcopy(self.snapshot)
            current[name]["seen"] -= 1
            self.assertFalse(ready(self.before, current, self.truth))
            for key, value in (("late", 6), ("attempts", [2]), ("seen", 300)):
                with self.subTest(name=name, key=key), self.assertRaises(RuntimeError):
                    bad = copy.deepcopy(self.snapshot)
                    bad[name][key] = value
                    ready(self.before, bad, self.truth)
        for name, window in self.snapshot.items():
            window["seen"] += 1 if name in (PROVINCE, SKU, CART) else 8
        self.assertTrue(ready(self.before, self.snapshot, self.truth, closed=True))

    def test_all_commits_must_cover_last_record_after_arrival(self):
        self.assertTrue(committed(self.snapshot, 1000))
        self.assertFalse(committed(self.snapshot, 1001))
        self.snapshot[CART]["committed"]["3"] = 9
        self.assertFalse(committed(self.snapshot, 1000))
        del self.snapshot[CART]["current"]["3"]
        self.assertFalse(committed(self.snapshot, 1000))

    def test_doris_requires_cent_match_and_each_channel(self):
        common = dict(home_uv=12, good_detail_uv=4, cart_add_uu=7, login_uu=2)
        truth = dict(total_gmv="19.21", province={"1": dict(order_count=2, order_amount="19.21")},
                     channel={"web": dict(uv_count=12, sv_count=13, pv_count=40)}, **common)
        observation = dict(day="2026-12-25", sku_gmv="19.210", keyword_rows=1,
                           province={"1": [2, "19.21"]}, channel={"web": [12, 13, 40]}, **common)
        check(observation, truth, "2026-12-25")
        for key, bad in (("province", {"1": [2, "19.20"]}), ("channel", {"web": [12, 13, 39]}),
                         ("sku_gmv", "19.22"), ("keyword_rows", 0), ("cart_add_uu", 8)):
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                check({**observation, key: bad}, truth, "2026-12-25")

    def test_bad_archive_or_member_rejected_before_extraction(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / "invalid.tar.gz"
            dest = Path(tmp) / "unpacked"
            with tarfile.open(archive, "w:gz") as f:
                info = tarfile.TarInfo("../outside")
                info.size = 1
                f.addfile(info, io.BytesIO(b"x"))
            with self.assertRaisesRegex(RuntimeError, "SHA256"):
                unpack(archive, "0" * 64, dest)
            with self.assertRaisesRegex(RuntimeError, "Invalid archive member"):
                unpack(archive, hashlib.sha256(archive.read_bytes()).hexdigest(), dest)
            self.assertFalse(dest.exists())
            self.assertFalse((Path(tmp) / "outside").exists())
