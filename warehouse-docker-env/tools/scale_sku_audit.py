"""Resolve a split SKU observation using original 2PC logs and both stores, without replay."""

import argparse
import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess

from load_generator import TZ_SHANGHAI
from scale_benchmark import DB, SKU, require, write


def loads(folder, end):
    start = json.loads((folder / "closed.json").read_text())["time"]
    fields = ("TxnId", "Label", "Status", "NumberTotalRows", "NumberLoadedRows",
              "NumberFilteredRows", "NumberUnselectedRows")
    rows = []
    for tm in ("flink-taskmanager1", "flink-taskmanager2"):
        text = subprocess.check_output(["docker", "logs", "--since", str(int(start)), "--until",
                                        str(int(end) + 1), tm], stderr=subprocess.STDOUT,
                                       text=True, errors="replace", timeout=60)
        for block in text.split(" - load Result ")[1:]:
            result, _ = json.JSONDecoder().raw_decode(block)
            if f"_{SKU}_" in result["Label"]:
                rows.append({k: result[k] for k in fields})
    return sorted(rows, key=lambda r: r["TxnId"])


def check_loads(rows, visible, initial, final, end):
    tx = {int(r["TransactionId"]): r for r in visible if f"_{SKU}_" in r["Label"]}
    require(len(rows) == len(tx) == 2 and {r["TxnId"] for r in rows} == tx.keys(), "SKU transaction set")
    published = []
    for row in rows:
        record = tx[row["TxnId"]]
        require(row["Status"] == "Success" and row["Label"] == record["Label"]
                and record["TransactionStatus"] == "VISIBLE" and record["LoadJobSourceType"] == "BACKEND_STREAMING"
                and row["NumberTotalRows"] == row["NumberLoadedRows"] > 0
                and row["NumberFilteredRows"] == row["NumberUnselectedRows"] == 0, "SKU transaction")
        published.append(datetime.fromisoformat(record["PublishTime"]).replace(tzinfo=TZ_SHANGHAI).timestamp())
    require(published[0] < published[1] <= end and rows[0]["NumberLoadedRows"] == initial
            and sum(r["NumberLoadedRows"] for r in rows) == final, "SKU split does not explain row change")


def check_windows(rows, truth):
    previous = None
    groups = details = 0
    total = Decimal(0)
    for slot, sku, n, source, doris in rows:
        key = int(slot), int(sku)
        require(0 <= key[0] < 86400 and key[0] % 10 == 0 and (previous is None or key > previous)
                and int(n) > 0 and Decimal(source) == Decimal(doris), f"SKU window mismatch: {key}")
        previous = key
        details += int(n)
        groups += 1
        total += Decimal(source)
    require(details == truth["order_detail_count"] and total == Decimal(truth["total_gmv"]), "SKU source totals")
    return groups


def validate(folder, online, truth):
    with (folder / "sku_windows.tsv").open(encoding="utf-8", newline="") as f:
        count = check_windows(csv.reader(f, delimiter="\t"), truth)
    records = json.loads((folder / "sku_loads.json").read_text())
    with (folder / "2pc.tsv").open(encoding="utf-8", newline="") as f:
        check_loads(records, csv.DictReader(f, delimiter="\t"), online["rows"][SKU], count, online["end"])
    print("SKU split verified:", [r["NumberLoadedRows"] for r in records], "windows:", count)
    return count


def collect(folder):
    import pymysql
    online = json.loads((folder / "online.json").read_text())
    day = date.fromisoformat(folder.name)
    truth = json.loads((folder / "expected.json").read_text())["by_date"][folder.name]
    records = loads(folder, online["end"])
    require(len(records) == 2, "Expected two SKU loads")
    with pymysql.connect(host="127.0.0.1", user="root", database="gmall", autocommit=True,
                         password=os.environ["MYSQL_ROOT_PASSWORD"]) as src, \
            pymysql.connect(host="127.0.0.1", user="root", database=DB, port=9030, autocommit=True,
                            password=os.environ.get("DORIS_ROOT_PASSWORD", "")) as dst:
        q = src.cursor()
        q.execute("SELECT (TIME_TO_SEC(TIME(create_time)) DIV 10)*10, sku_id, COUNT(*), SUM(split_total_amount) "
                  "FROM order_detail WHERE create_time >= %s AND create_time < %s GROUP BY 1,2",
                  (day, day + timedelta(days=1)))
        expected = {(int(t), int(k)): (int(n), v) for t, k, n, v in q.fetchall()}
        require(len(expected) == q.rowcount, "Duplicate source windows")
        q = dst.cursor()
        q.execute(f"SELECT stt,edt,sku_id,order_amount FROM {SKU} WHERE cur_date=%s", (day,))
        actual = {}
        for start, end, sku, amount in q.fetchall():
            require(start.date() == day and end-start == timedelta(seconds=10), "Invalid Doris window")
            actual[(start.hour*3600 + start.minute*60 + start.second, int(sku))] = amount
        require(len(actual) == q.rowcount and expected.keys() == actual.keys(), "Missing or duplicate SKU windows")
    rows = [(*k, *expected[k], actual[k]) for k in sorted(expected)]
    check_windows(rows, truth)
    with (folder / "2pc.tsv").open(encoding="utf-8", newline="") as f:
        check_loads(records, csv.DictReader(f, delimiter="\t"), online["rows"][SKU], len(rows), online["end"])
    with (folder / "sku_windows.tsv").open("x", encoding="utf-8", newline="") as f:
        csv.writer(f, delimiter="\t", lineterminator="\n").writerows(rows)
    write(folder / "sku_loads.json", records)
    validate(folder, online, truth)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    collect(parser.parse_args().folder)
