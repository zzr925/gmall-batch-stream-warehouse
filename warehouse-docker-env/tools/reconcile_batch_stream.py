#!/usr/bin/env python3
"""Reconcile offline ADS metrics (MySQL gmall_report) against realtime DWS metrics (Doris) and optional ground truth."""

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple

TZ_SHANGHAI = timezone(timedelta(hours=8))
CENT = Decimal("0.01")

ALL_DWS_TABLES = [
    "dws_trade_province_order_window",
    "dws_trade_sku_order_window",
    "dws_trade_cart_add_uu_window",
    "dws_traffic_vc_ch_ar_is_new_page_view_window",
    "dws_traffic_home_detail_page_view_window",
    "dws_traffic_source_keyword_page_view_window",
    "dws_user_user_login_window",
]


def parse_args() -> argparse.Namespace:
    default_date = datetime.now(TZ_SHANGHAI).strftime("%Y-%m-%d")
    parser = argparse.ArgumentParser(description="Batch vs Stream reconciliation between MySQL ADS and Doris DWS")
    parser.add_argument("--date", default=default_date, help="Target business date YYYY-MM-DD")
    parser.add_argument("--mysql-host", default="127.0.0.1")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default=os.environ.get("MYSQL_ROOT_PASSWORD", "root123456"))
    parser.add_argument("--mysql-db", default="gmall_report")
    parser.add_argument("--doris-host", default="127.0.0.1")
    parser.add_argument("--doris-port", type=int, default=9030)
    parser.add_argument("--doris-user", default="root")
    parser.add_argument("--doris-password", default=os.environ.get("DORIS_ROOT_PASSWORD", ""))
    parser.add_argument("--doris-db", default="realtime_warehouse")
    parser.add_argument(
        "--tolerance",
        type=float,
        default=0.0,
        help="Max allowed relative GMV diff (default 0.0 = exact cent match)",
    )
    parser.add_argument("--expected", help="Optional path to ground-truth JSON produced by load_generator.py")
    parser.add_argument(
        "--check-all-dws",
        action="store_true",
        help="Assert all 7 Doris DWS tables have non-zero row counts for --date",
    )
    parser.add_argument("--output", help="Optional path to write Markdown reconciliation report")
    return parser.parse_args()


def to_decimal(val: Any) -> Decimal:
    if val is None:
        return Decimal("0.00")
    return Decimal(str(val)).quantize(CENT, rounding=ROUND_HALF_UP)


def rel_diff(a: Decimal, b: Decimal) -> Decimal:
    if a == b:
        return Decimal("0")
    denom = max(abs(a), abs(b), Decimal("1"))
    return abs(a - b) / denom


def within_tolerance(a: Decimal, b: Decimal, tol: Decimal) -> bool:
    if tol <= Decimal("0"):
        return a == b
    return rel_diff(a, b) <= tol


def evaluate_reconciliation(
    date_str: str,
    offline_prov: Dict[str, Tuple[str, int, Decimal]],
    realtime_prov: Dict[str, Tuple[str, int, Decimal]],
    offline_ch: Dict[str, Tuple[int, int]],
    realtime_ch: Dict[str, Tuple[int, int]],
    offline_funnel: Tuple[int, int],
    realtime_funnel: Tuple[int, int],
    tolerance: Decimal,
    expected_date_truth: Optional[Dict[str, Any]] = None,
    dws_counts: Optional[Dict[str, int]] = None,
) -> List[str]:
    failures: List[str] = []

    off_orders = sum(v[1] for v in offline_prov.values())
    off_gmv = sum((v[2] for v in offline_prov.values()), Decimal("0.00"))
    rt_orders = sum(v[1] for v in realtime_prov.values())
    rt_gmv = sum((v[2] for v in realtime_prov.values()), Decimal("0.00"))

    if off_orders <= 0:
        failures.append(f"Offline order_count is non-positive ({off_orders}) for {date_str}")
    if rt_orders <= 0:
        failures.append(f"Realtime order_count is non-positive ({rt_orders}) for {date_str}")
    if off_orders != rt_orders:
        failures.append(f"Order count mismatch: offline={off_orders}, realtime={rt_orders}")
    if not within_tolerance(off_gmv, rt_gmv, tolerance):
        failures.append(f"Total GMV mismatch: offline={off_gmv:.2f}, realtime={rt_gmv:.2f}, tol={tolerance}")

    if set(offline_prov.keys()) != set(realtime_prov.keys()):
        only_off = sorted(set(offline_prov.keys()) - set(realtime_prov.keys()))
        only_rt = sorted(set(realtime_prov.keys()) - set(offline_prov.keys()))
        failures.append(f"Province key mismatch: only_offline={only_off}, only_realtime={only_rt}")
    else:
        for pid in sorted(offline_prov.keys()):
            _, o_cnt, o_amt = offline_prov[pid]
            _, r_cnt, r_amt = realtime_prov[pid]
            if o_cnt != r_cnt:
                failures.append(f"Province {pid} order_count mismatch: offline={o_cnt}, realtime={r_cnt}")
            if not within_tolerance(o_amt, r_amt, tolerance):
                failures.append(f"Province {pid} order_amount mismatch: offline={o_amt:.2f}, realtime={r_amt:.2f}")

    if not offline_ch or not realtime_ch:
        failures.append(f"Missing channel traffic data: offline_channels={len(offline_ch)}, realtime_channels={len(realtime_ch)}")
    elif set(offline_ch.keys()) != set(realtime_ch.keys()):
        only_off = sorted(set(offline_ch.keys()) - set(realtime_ch.keys()))
        only_rt = sorted(set(realtime_ch.keys()) - set(offline_ch.keys()))
        failures.append(f"Channel key mismatch: only_offline={only_off}, only_realtime={only_rt}")
    else:
        for ch in sorted(offline_ch.keys()):
            ouv, osv = offline_ch[ch]
            ruv, rsv = realtime_ch[ch]
            if ouv != ruv:
                failures.append(f"Channel {ch} UV mismatch: offline={ouv}, realtime={ruv}")
            if osv != rsv:
                failures.append(f"Channel {ch} SV mismatch: offline={osv}, realtime={rsv}")

    if offline_funnel[0] <= 0 or realtime_funnel[0] <= 0:
        failures.append(f"Home UV must be > 0: offline={offline_funnel[0]}, realtime={realtime_funnel[0]}")
    if offline_funnel[0] != realtime_funnel[0]:
        failures.append(f"Home UV mismatch: offline={offline_funnel[0]}, realtime={realtime_funnel[0]}")
    if offline_funnel[1] != realtime_funnel[1]:
        failures.append(f"Good Detail UV mismatch: offline={offline_funnel[1]}, realtime={realtime_funnel[1]}")

    if expected_date_truth is not None:
        exp_orders = int(expected_date_truth["order_count"])
        exp_gmv = to_decimal(expected_date_truth["total_gmv"])
        if off_orders != exp_orders or rt_orders != exp_orders:
            failures.append(f"Expected order_count={exp_orders}, got offline={off_orders}, realtime={rt_orders}")
        if not within_tolerance(off_gmv, exp_gmv, tolerance) or not within_tolerance(rt_gmv, exp_gmv, tolerance):
            failures.append(f"Expected total_gmv={exp_gmv:.2f}, got offline={off_gmv:.2f}, realtime={rt_gmv:.2f}")

        exp_prov = expected_date_truth.get("province", {})
        if set(exp_prov.keys()) != set(offline_prov.keys()) or set(exp_prov.keys()) != set(realtime_prov.keys()):
            failures.append("Expected province keys mismatch with offline/realtime")
        else:
            for pid, p_exp in exp_prov.items():
                ec = int(p_exp["order_count"])
                ea = to_decimal(p_exp["order_amount"])
                if offline_prov[pid][1] != ec or realtime_prov[pid][1] != ec:
                    failures.append(f"Province {pid} vs expected order_count={ec}: offline={offline_prov[pid][1]}, realtime={realtime_prov[pid][1]}")
                if not within_tolerance(offline_prov[pid][2], ea, tolerance) or not within_tolerance(realtime_prov[pid][2], ea, tolerance):
                    failures.append(f"Province {pid} vs expected amount={ea:.2f}: offline={offline_prov[pid][2]:.2f}, realtime={realtime_prov[pid][2]:.2f}")

        exp_ch = expected_date_truth.get("channel", {})
        if set(exp_ch.keys()) != set(offline_ch.keys()) or set(exp_ch.keys()) != set(realtime_ch.keys()):
            failures.append("Expected channel keys mismatch with offline/realtime")
        else:
            for ch, c_exp in exp_ch.items():
                euv = int(c_exp["uv_count"])
                esv = int(c_exp["sv_count"])
                if offline_ch[ch][0] != euv or realtime_ch[ch][0] != euv:
                    failures.append(f"Channel {ch} vs expected UV={euv}: offline={offline_ch[ch][0]}, realtime={realtime_ch[ch][0]}")
                if offline_ch[ch][1] != esv or realtime_ch[ch][1] != esv:
                    failures.append(f"Channel {ch} vs expected SV={esv}: offline={offline_ch[ch][1]}, realtime={realtime_ch[ch][1]}")

        exp_home = int(expected_date_truth.get("home_uv", 0))
        exp_detail = int(expected_date_truth.get("good_detail_uv", 0))
        if offline_funnel[0] != exp_home or realtime_funnel[0] != exp_home:
            failures.append(f"Expected home_uv={exp_home}, got offline={offline_funnel[0]}, realtime={realtime_funnel[0]}")
        if offline_funnel[1] != exp_detail or realtime_funnel[1] != exp_detail:
            failures.append(f"Expected good_detail_uv={exp_detail}, got offline={offline_funnel[1]}, realtime={realtime_funnel[1]}")

    if dws_counts is not None:
        for tbl in ALL_DWS_TABLES:
            cnt = dws_counts.get(tbl, 0)
            if cnt <= 0:
                failures.append(f"Doris DWS table {tbl} has 0 rows for cur_date={date_str}")

    return failures


def main() -> int:
    args = parse_args()
    import pymysql

    tol = Decimal(str(args.tolerance))
    expected_date_truth: Optional[Dict[str, Any]] = None
    if args.expected:
        manifest = json.loads(Path(args.expected).read_text(encoding="utf-8"))
        by_date = manifest.get("by_date", {})
        if args.date not in by_date:
            print(f"[ERROR] Target date {args.date} not present in expected manifest {args.expected}", file=sys.stderr)
            return 1
        expected_date_truth = by_date[args.date]

    mysql_conn = pymysql.connect(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_password,
        database=args.mysql_db,
        charset="utf8mb4",
    )
    doris_conn = pymysql.connect(
        host=args.doris_host,
        port=args.doris_port,
        user=args.doris_user,
        password=args.doris_password,
        database=args.doris_db,
        charset="utf8mb4",
    )

    try:
        m_cur = mysql_conn.cursor()
        d_cur = doris_conn.cursor()

        m_cur.execute(
            "SELECT province_id, COALESCE(province_name, province_id), COALESCE(order_count, 0), "
            "CAST(COALESCE(order_total_amount, 0) AS CHAR) "
            "FROM ads_order_by_province WHERE dt=%s AND recent_days=1",
            (args.date,),
        )
        offline_prov: Dict[str, Tuple[str, int, Decimal]] = {
            str(r[0]): (str(r[1]), int(r[2]), to_decimal(r[3])) for r in m_cur.fetchall()
        }

        d_cur.execute(
            "SELECT province_id, COALESCE(province_name, CAST(province_id AS CHAR)), "
            "COALESCE(SUM(order_count), 0), CAST(COALESCE(SUM(order_amount), 0) AS CHAR) "
            "FROM dws_trade_province_order_window WHERE cur_date=%s "
            "GROUP BY province_id, province_name",
            (args.date,),
        )
        realtime_prov: Dict[str, Tuple[str, int, Decimal]] = {
            str(r[0]): (str(r[1]), int(r[2]), to_decimal(r[3])) for r in d_cur.fetchall()
        }

        off_orders = sum(v[1] for v in offline_prov.values())
        off_gmv = sum((v[2] for v in offline_prov.values()), Decimal("0.00"))
        rt_orders = sum(v[1] for v in realtime_prov.values())
        rt_gmv = sum((v[2] for v in realtime_prov.values()), Decimal("0.00"))
        gmv_diff_ratio = rel_diff(off_gmv, rt_gmv)

        m_cur.execute(
            "SELECT channel, COALESCE(uv_count, 0), COALESCE(sv_count, 0) "
            "FROM ads_traffic_stats_by_channel WHERE dt=%s AND recent_days=1",
            (args.date,),
        )
        offline_ch = {str(r[0]): (int(r[1]), int(r[2])) for r in m_cur.fetchall()}

        d_cur.execute(
            "SELECT ch, COALESCE(SUM(uv_ct), 0), COALESCE(SUM(sv_ct), 0) "
            "FROM dws_traffic_vc_ch_ar_is_new_page_view_window WHERE cur_date=%s GROUP BY ch",
            (args.date,),
        )
        realtime_ch = {str(r[0]): (int(r[1]), int(r[2])) for r in d_cur.fetchall()}

        m_cur.execute(
            "SELECT COALESCE(home_count, 0), COALESCE(good_detail_count, 0) "
            "FROM ads_user_action WHERE dt=%s",
            (args.date,),
        )
        m_row = m_cur.fetchone() or (0, 0)
        offline_funnel = (int(m_row[0]), int(m_row[1]))

        d_cur.execute(
            "SELECT COALESCE(SUM(home_uv_ct), 0), COALESCE(SUM(good_detail_uv_ct), 0) "
            "FROM dws_traffic_home_detail_page_view_window WHERE cur_date=%s",
            (args.date,),
        )
        d_row = d_cur.fetchone() or (0, 0)
        realtime_funnel = (int(d_row[0]), int(d_row[1]))

        dws_counts: Optional[Dict[str, int]] = None
        if args.check_all_dws:
            dws_counts = {}
            for tbl in ALL_DWS_TABLES:
                d_cur.execute(f"SELECT COUNT(1) FROM {tbl} WHERE cur_date=%s", (args.date,))
                dws_counts[tbl] = int((d_cur.fetchone() or (0,))[0])

        failures = evaluate_reconciliation(
            args.date,
            offline_prov,
            realtime_prov,
            offline_ch,
            realtime_ch,
            offline_funnel,
            realtime_funnel,
            tol,
            expected_date_truth,
            dws_counts,
        )

        lines = [
            f"# Batch vs Stream Reconciliation ({args.date})",
            "",
            "## 1. Core Summary",
            "",
            "| Metric | Offline (MySQL ADS) | Realtime (Doris DWS) | Relative Diff |",
            "| :--- | ---: | ---: | ---: |",
            f"| Order Count | {off_orders} | {rt_orders} | {rel_diff(Decimal(off_orders), Decimal(rt_orders)):.4%} |",
            f"| Total GMV | {off_gmv:.2f} | {rt_gmv:.2f} | {gmv_diff_ratio:.4%} |",
            f"| Home UV | {offline_funnel[0]} | {realtime_funnel[0]} | {rel_diff(Decimal(offline_funnel[0]), Decimal(realtime_funnel[0])):.4%} |",
            f"| Good Detail UV | {offline_funnel[1]} | {realtime_funnel[1]} | {rel_diff(Decimal(offline_funnel[1]), Decimal(realtime_funnel[1])):.4%} |",
            "",
        ]
        if expected_date_truth is not None:
            truth = expected_date_truth
            lines.extend([
                f"Generator: {truth['order_count']} orders, GMV {to_decimal(truth['total_gmv']):.2f}, "
                f"home UV {truth.get('home_uv', 0)}, detail UV {truth.get('good_detail_uv', 0)}; "
                f"{len(truth.get('province', {}))} provinces and {len(truth.get('channel', {}))} channels checked.",
                "",
            ])
        lines.extend([
            "## 2. Province Breakdown",
            "",
            "| Province ID | Name | Offline Orders | Realtime Orders | Offline GMV | Realtime GMV | Diff % |",
            "| :--- | :--- | ---: | ---: | ---: | ---: | ---: |",
        ])

        all_provs = sorted(
            set(offline_prov.keys()) | set(realtime_prov.keys()),
            key=lambda x: int(x) if x.isdigit() else 999,
        )
        for pid in all_provs:
            o_name, o_cnt, o_amt = offline_prov.get(pid, (realtime_prov.get(pid, (pid, 0, Decimal("0.00")))[0], 0, Decimal("0.00")))
            _, r_cnt, r_amt = realtime_prov.get(pid, (o_name, 0, Decimal("0.00")))
            lines.append(
                f"| {pid} | {o_name} | {o_cnt} | {r_cnt} | {o_amt:.2f} | {r_amt:.2f} | {rel_diff(o_amt, r_amt):.2%} |"
            )

        lines.extend(
            [
                "",
                "## 3. Channel Traffic Breakdown",
                "",
                "| Channel | Offline UV | Realtime UV | Offline SV | Realtime SV |",
                "| :--- | ---: | ---: | ---: | ---: |",
            ]
        )
        for ch in sorted(set(offline_ch.keys()) | set(realtime_ch.keys())):
            ouv, osv = offline_ch.get(ch, (0, 0))
            ruv, rsv = realtime_ch.get(ch, (0, 0))
            lines.append(f"| {ch} | {ouv} | {ruv} | {osv} | {rsv} |")

        if dws_counts is not None:
            lines.extend(["", "## 4. All Doris DWS Row Counts", "", "| Table | Row Count |", "| :--- | ---: |"])
            for tbl in ALL_DWS_TABLES:
                lines.append(f"| {tbl} | {dws_counts.get(tbl, 0)} |")

        passed = len(failures) == 0
        lines.extend(
            [
                "",
                f"**Tolerance**: `{tol:.4%}` | **Status**: `{'PASS' if passed else 'FAIL'}`",
            ]
        )
        if failures:
            lines.extend(["", "## Failures", ""])
            for f in failures:
                lines.append(f"- {f}")

        report = "\n".join(lines) + "\n"
        print(report)
        if args.output:
            out_path = Path(args.output)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(report, encoding="utf-8")

        return 0 if passed else 1
    finally:
        mysql_conn.close()
        doris_conn.close()


if __name__ == "__main__":
    sys.exit(main())
