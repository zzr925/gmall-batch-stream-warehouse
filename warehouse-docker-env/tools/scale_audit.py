"""Record independent, read-only Doris aggregates so results can be rechecked without the cluster."""

import argparse
from datetime import date
from decimal import Decimal
import os
from pathlib import Path
import subprocess

from scale_benchmark import CART, DB, HOME, KEYWORD, LOGIN, PROVINCE, ROOT, SKU, TRAFFIC, require, write
from scale_report import read


def collect(cursor, day):
    def query(table, fields, suffix=""):
        cursor.execute(f"SELECT {fields} FROM {table} WHERE cur_date=%s {suffix}", (day,))
        return cursor.fetchall()

    prov = query(PROVINCE, "province_id,sum(order_count),sum(order_amount)", "GROUP BY province_id")
    channels = query(TRAFFIC, "ch,sum(uv_ct),sum(sv_ct),sum(pv_ct)", "GROUP BY ch")
    funnel = query(HOME, "sum(home_uv_ct),sum(good_detail_uv_ct)")[0]
    return dict(day=day, province={str(p): [int(n), str(amount)] for p, n, amount in prov},
                channel={str(k): [int(uv), int(sv), int(pv)] for k, uv, sv, pv in channels},
                home_uv=int(funnel[0]), good_detail_uv=int(funnel[1]),
                sku_gmv=str(query(SKU, "sum(order_amount)")[0][0]),
                cart_add_uu=int(query(CART, "sum(cart_add_uu_ct)")[0][0]),
                login_uu=int(query(LOGIN, "sum(uu_ct)")[0][0]),
                keyword_rows=int(query(KEYWORD, "count(*)")[0][0]))


def check(actual, truth, day):
    require(actual["day"] == day and actual["keyword_rows"] > 0, "Wrong date or missing keywords")
    require(Decimal(actual["sku_gmv"]) == Decimal(truth["total_gmv"]), "SKU GMV")
    require({k: (n, Decimal(v)) for k, (n, v) in actual["province"].items()} ==
            {k: (r["order_count"], Decimal(r["order_amount"])) for k, r in truth["province"].items()},
            "Province counts or amounts")
    check_channels(actual["channel"], truth)
    for key in ("home_uv", "good_detail_uv", "cart_add_uu", "login_uu"):
        require(actual[key] == truth[key], key)


def check_channels(channels, truth):
    require(channels == {k: [r["uv_count"], r["sv_count"], r["pv_count"]]
                         for k, r in truth["channel"].items()}, "Channel UV/SV/PV")


def offline_channels(day):
    # ADS stores a rounded average, not PV. Query the session partition directly.
    day = date.fromisoformat(day).isoformat()
    sql = f"""SELECT channel, COUNT(DISTINCT mid_id), COUNT(*), SUM(page_count_1d)
              FROM gmall.dws_traffic_session_page_view_1d WHERE dt='{day}' GROUP BY channel"""
    text = subprocess.check_output([ROOT / "scripts/shims/hive", "-S", "-e", sql],
                                   env={**os.environ, "SCALE_HIVE_HEAP_MB": "4096"},
                                   text=True, encoding="utf-8", timeout=600)
    channels = {}
    for line in text.splitlines():
        key, uv, sv, pv = line.split("\t")
        require(key not in channels, "Repeated offline channel")
        channels[key] = [int(uv), int(sv), int(pv)]
    return channels


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="+")
    parser.add_argument("--offline-channels", action="store_true", help="Also query the final offline DWS partition")
    args = parser.parse_args()
    import pymysql
    with pymysql.connect(host="127.0.0.1", user="root", port=9030, database=DB, autocommit=True,
                         password=os.environ.get("DORIS_ROOT_PASSWORD", "")) as conn:
        for folder in args.folder:
            day = date.fromisoformat(folder.name).isoformat()
            require((folder / "online.json").is_file(), "No successful online run")
            recorded = collect(conn.cursor(), day)
            check(recorded, read(folder / "expected.json")["by_date"][day], day)
            path = folder / "doris.json"
            if path.exists():
                require(read(path) == recorded, "Doris output changed since audit")
            else:
                write(path, recorded)
            print(day, "Doris audit passed")
            if args.offline_channels:
                require((folder / "reconcile.done").is_file(), "Wait for offline reconciliation")
                channels = offline_channels(day)
                require(channels == recorded["channel"], "Offline DWS channel UV/SV/PV mismatch")
                path = folder / "offline_channels.json"
                if path.exists():
                    require(read(path) == channels, "Offline channels changed since audit")
                else:
                    write(path, channels)
                print(day, len(channels), "channels,", sum(row[2] for row in channels.values()), "PV matched")
