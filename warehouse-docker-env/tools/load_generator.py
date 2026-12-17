#!/usr/bin/env python3
"""Parameterized same-source load generator for MySQL (gmall) and user behavior logs."""

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import os
from pathlib import Path
import random
import subprocess
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
import urllib.request
import uuid

TZ_SHANGHAI = timezone(timedelta(hours=8))
CENT = Decimal("0.01")

MODE_PRESETS: Dict[str, Tuple[int, int, int]] = {
    "smoke": (3, 300, 1500),
    "benchmark": (7, 20000, 80000),
    "stress": (10, 100000, 300000),
}

DEFAULT_SKUS: List[Tuple[int, int, str, float]] = [
    (1, 1, "Redmi K70", 2499.00),
    (2, 1, "小米14 Pro", 4999.00),
    (3, 2, "联想拯救者Y9000P", 9999.00),
    (4, 3, "Apple iPhone 15", 5999.00),
    (5, 4, "科沃斯扫地机器人", 3299.00),
    (6, 5, "纯棉商务衬衫", 299.00),
]

DEFAULT_PROVINCES = list(range(1, 35))
CHANNELS = ["Appstore", "xiaomi", "huawei", "oppo", "vivo", "wandoujia", "web"]
BRANDS = ["Xiaomi", "Apple", "Huawei", "OPPO", "vivo", "Honor", "Samsung"]
OS_LIST = ["Android 13", "Android 14", "iOS 17.2", "HarmonyOS 4"]
VERSIONS = ["v2.1.132", "v2.1.134", "v2.2.0"]
KEYWORDS = ["轻薄本", "拯救者", "联想", "小米", "iPhone", "扫地机器人", "衬衫", "蓝牙耳机", "跑鞋"]
PAYMENT_WAYS = ["1101", "1102", "1103"]
APPRAISES = ["1201", "1201", "1201", "1202", "1203"]
PHONE_PREFIXES = ["135", "136", "137", "138", "139", "150", "151", "158", "186", "188"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synchronized MySQL + log data for gmall")
    parser.add_argument("--mode", choices=["smoke", "benchmark", "stress", "custom"], default="smoke")
    parser.add_argument("--start-date", help="First business date (YYYY-MM-DD); defaults to today-(days-1)")
    parser.add_argument("--days", type=int, help="Number of simulated business days")
    parser.add_argument("--orders-per-day", type=int, help="Orders generated per day")
    parser.add_argument("--logs-per-day", type=int, help="Behavior page events generated per day")
    parser.add_argument("--batch-size", type=int, default=1000, help="SQL/file flush batch size")
    parser.add_argument("--qps", type=float, default=0.0, help="Throttle rate in events/sec (0 = unlimited)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--target", choices=["both", "mysql", "log"], default="both")
    parser.add_argument("--log-output", choices=["file", "kafka"], default="file")
    parser.add_argument("--time-mode", choices=["ordered", "realtime", "random"], default="ordered")
    parser.add_argument("--max-jitter-sec", type=int, default=2, help="Max +/- timestamp jitter in ordered mode")
    parser.add_argument("--expected-output", help="Optional path to write independent Ground-Truth JSON manifest")
    parser.add_argument("--wait-trade-windows", action="store_true",
                        help="For an isolated realtime test, delay the terminal order until both DWS windows catch up")
    parser.add_argument(
        "--emit-watermark-flush",
        action="store_true",
        help="Emit one benign next-day event to close final 10s traffic windows on last target day",
    )
    parser.add_argument(
        "--applog-dir",
        default=str(Path(__file__).resolve().parents[1] / "runtime" / "applog"),
        help="Directory for generated app-YYYY-MM-DD.log NDJSON files",
    )
    parser.add_argument("--mysql-host", default="127.0.0.1")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default=os.environ.get("MYSQL_ROOT_PASSWORD", "root123456"))
    parser.add_argument("--mysql-db", default="gmall")
    parser.add_argument("--kafka-brokers", default="127.0.0.1:9092")
    parser.add_argument("--log-topic", default="topic_log")
    parser.add_argument("--dry-run", action="store_true", help="Print plan and sample payload without writing")
    return parser.parse_args()


def resolve_scale(args: argparse.Namespace) -> Tuple[int, int, int]:
    if args.mode in MODE_PRESETS:
        d_days, d_orders, d_logs = MODE_PRESETS[args.mode]
    else:
        d_days, d_orders, d_logs = 1, 100, 500
    days = args.days if args.days is not None else d_days
    orders = args.orders_per_day if args.orders_per_day is not None else d_orders
    logs = args.logs_per_day if args.logs_per_day is not None else d_logs
    return days, orders, logs


def to_money(val: Any) -> Decimal:
    return Decimal(str(val)).quantize(CENT, rounding=ROUND_HALF_UP)


def make_day_timestamp(
    day_str: str,
    idx: int,
    total: int,
    rng: random.Random,
    time_mode: str,
    max_jitter_sec: int,
) -> Tuple[str, int]:
    base_dt = datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=TZ_SHANGHAI)
    if time_mode == "realtime":
        now = datetime.now(TZ_SHANGHAI)
        if now.strftime("%Y-%m-%d") == day_str:
            dt = now
        else:
            dt = datetime.combine(base_dt.date(), now.time(), tzinfo=TZ_SHANGHAI)
        ms = int(dt.timestamp() * 1000)
        return dt.strftime("%Y-%m-%d %H:%M:%S"), ms

    if time_mode == "ordered":
        span_start = 300
        span_len = 85200
        if total > 1:
            base_sec = span_start + int((idx / float(total - 1)) * span_len)
        else:
            base_sec = 43200
        jitter = rng.randint(-max_jitter_sec, max_jitter_sec) if max_jitter_sec > 0 else 0
        offset_sec = max(0, min(86390, base_sec + jitter))
        dt = base_dt + timedelta(seconds=offset_sec)
        ms = int(dt.timestamp() * 1000) + rng.randint(0, 999)
        return dt.strftime("%Y-%m-%d %H:%M:%S"), ms

    offset_sec = rng.randint(0, 86399)
    dt = base_dt + timedelta(seconds=offset_sec)
    ms = int(dt.timestamp() * 1000) + rng.randint(0, 999)
    return dt.strftime("%Y-%m-%d %H:%M:%S"), ms


def deterministic_device_profile(uid_seed: int) -> Tuple[str, str, str]:
    brand = BRANDS[uid_seed % len(BRANDS)]
    model = f"{brand} X{10 + (uid_seed % 6)}"
    os_name = OS_LIST[uid_seed % len(OS_LIST)]
    return brand, model, os_name


def build_common(
    uid_seed: int,
    user_id: Optional[int],
    province_id: int,
    channel: str,
    version: str,
    is_new: str,
    sid: str,
) -> Dict[str, Any]:
    brand, model, os_name = deterministic_device_profile(uid_seed)
    return {
        "ar": str(province_id),
        "ba": brand,
        "ch": channel,
        "is_new": is_new,
        "md": model,
        "mid": f"mid_{uid_seed:06d}",
        "os": os_name,
        "sid": sid,
        "uid": str(user_id) if user_id is not None else None,
        "vc": version,
    }


def build_start_event(common: Dict[str, Any], ts_ms: int, rng: random.Random) -> Dict[str, Any]:
    return {
        "common": dict(common),
        "start": {
            "entry": "icon",
            "loading_time": rng.randint(300, 3000),
            "open_ad_id": rng.randint(1, 3),
            "open_ad_ms": rng.randint(1000, 3000),
            "open_ad_skip_ms": 0,
        },
        "ts": ts_ms,
    }


def build_page_event(
    common: Dict[str, Any],
    page: Dict[str, Any],
    ts_ms: int,
    sku_id: int,
    rng: random.Random,
) -> Dict[str, Any]:
    event: Dict[str, Any] = {"common": dict(common), "page": page, "ts": ts_ms}
    if rng.random() < 0.45:
        event["displays"] = [
            {
                "display_type": rng.choice(["promotion", "query", "recommend"]),
                "item": str(sku_id),
                "item_type": "sku_id",
                "pos_seq": 0,
                "pos_id": str(rng.randint(1, 10)),
            }
        ]
    if page["page_id"] == "good_detail" and rng.random() < 0.40:
        event["actions"] = [
            {
                "action_id": rng.choice(["favor_add", "cart_add"]),
                "item": str(sku_id),
                "item_type": "sku_id",
                "ts": ts_ms + rng.randint(50, 500),
            }
        ]
    if rng.random() < 0.02:
        event["err"] = {"error_code": 5001, "msg": "simulated timeout"}
    return event


def generate_day_sessions(
    day_str: str,
    logs_per_day: int,
    user_pool: Sequence[int],
    skus: Sequence[Tuple[int, int, str, float]],
    provinces: Sequence[int],
    rng: random.Random,
    time_mode: str,
    max_jitter_sec: int,
    emit: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    base_dt = datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=TZ_SHANGHAI)
    day_start_ms = int(base_dt.timestamp() * 1000)
    day_end_ms = day_start_ms + 86399 * 1000 + 999

    events: List[Dict[str, Any]] = []
    send = events.append if emit is None else emit
    emitted_pages = 0

    ch_mids: Dict[str, Set[str]] = {}
    ch_sv: Dict[str, int] = {}
    ch_pv: Dict[str, int] = {}
    home_mids: Set[str] = set()
    good_detail_mids: Set[str] = set()
    login_uids: Set[str] = set()
    keyword_events = 0

    while emitted_pages < logs_per_day:
        rem = logs_per_day - emitted_pages
        uid = rng.choice(user_pool) if rng.random() < 0.85 else None
        uid_seed = uid if uid is not None else rng.randint(1, 50000)
        sku_id = rng.choice(skus)[0]
        prov = rng.choice(provinces)
        ch = rng.choice(CHANNELS)
        vc = rng.choice(VERSIONS)
        is_new = "1" if rng.random() < 0.2 else "0"
        sid = str(uuid.UUID(int=rng.getrandbits(128), version=4))
        common = build_common(uid_seed, uid, prov, ch, vc, is_new, sid)
        mid = common["mid"]

        _, sess_ms = make_day_timestamp(
            day_str, emitted_pages, max(1, logs_per_day), rng, time_mode, max_jitter_sec
        )
        sess_ms = min(sess_ms, day_end_ms - 10000)

        if rng.random() < 0.35:
            start_ts = max(day_start_ms, sess_ms - rng.randint(200, 800))
            send(build_start_event(common, start_ts, rng))

        pages: List[Dict[str, Any]] = []
        if rem >= 2 and uid is not None and rng.random() < 0.25:
            pages.append({"during_time": rng.randint(1500, 8000), "page_id": "login"})
            pages.append(
                {
                    "during_time": rng.randint(1200, 18000),
                    "last_page_id": "login",
                    "page_id": "home",
                }
            )
        else:
            pages.append({"during_time": rng.randint(1200, 18000), "page_id": "home"})

        rem_after_entry = rem - len(pages)
        if rem_after_entry >= 2 and rng.random() < 0.50:
            pages.append(
                {
                    "during_time": rng.randint(1000, 6000),
                    "last_page_id": "home",
                    "page_id": "search",
                }
            )
            pages.append(
                {
                    "during_time": rng.randint(2000, 25000),
                    "item": rng.choice(KEYWORDS),
                    "item_type": "keyword",
                    "last_page_id": "search",
                    "page_id": "good_list",
                }
            )
            if rem_after_entry >= 3 and rng.random() < 0.70:
                pages.append(
                    {
                        "during_time": rng.randint(3000, 45000),
                        "item": str(sku_id),
                        "item_type": "sku_id",
                        "last_page_id": "good_list",
                        "page_id": "good_detail",
                    }
                )
        elif rem_after_entry >= 1:
            pages.append(
                {
                    "during_time": rng.randint(3000, 45000),
                    "item": str(sku_id),
                    "item_type": "sku_id",
                    "last_page_id": "home",
                    "page_id": "good_detail",
                }
            )

        ch_mids.setdefault(ch, set()).add(mid)
        ch_sv[ch] = ch_sv.get(ch, 0) + 1

        cur_ts = sess_ms
        for p_idx, page in enumerate(pages):
            if p_idx > 0:
                cur_ts = min(day_end_ms, cur_ts + rng.randint(1000, 2500))
            send(build_page_event(common, page, cur_ts, sku_id, rng))
            emitted_pages += 1
            ch_pv[ch] = ch_pv.get(ch, 0) + 1
            pid = page["page_id"]
            if pid == "home":
                home_mids.add(mid)
            elif pid == "good_detail":
                good_detail_mids.add(mid)
            if uid is not None and page.get("last_page_id") in ("login", "register"):
                login_uids.add(str(uid))
            if page.get("last_page_id") == "search" and page.get("item_type") == "keyword" and page.get("item"):
                keyword_events += 1

    channel_truth = {
        ch: {
            "uv_count": len(ch_mids[ch]),
            "sv_count": ch_sv.get(ch, 0),
            "pv_count": ch_pv.get(ch, 0),
        }
        for ch in sorted(ch_mids.keys())
    }
    truth = {
        "channel": channel_truth,
        "home_uv": len(home_mids),
        "good_detail_uv": len(good_detail_mids),
        "login_uu": len(login_uids),
        "keyword_events": keyword_events,
    }
    return events, truth


def build_watermark_flush_events(next_day_str: str) -> List[Dict[str, Any]]:
    base_dt = datetime.strptime(next_day_str, "%Y-%m-%d").replace(tzinfo=TZ_SHANGHAI) + timedelta(minutes=1)
    ts_ms = int(base_dt.timestamp() * 1000)
    out: List[Dict[str, Any]] = []
    for p in range(4):
        sid = f"00000000-0000-4000-8000-00000000000{p}"
        common = build_common(999990 + p, 999990 + p, 1, "web", VERSIONS[0], "0", sid)
        out.append(
            {
                "common": common,
                "page": {
                    "during_time": 1000,
                    "last_page_id": "login",
                    "page_id": "home",
                },
                "ts": ts_ms + p,
            }
        )
        out.append(
            {
                "common": common,
                "page": {
                    "during_time": 1000,
                    "item": "flush",
                    "item_type": "keyword",
                    "last_page_id": "search",
                    "page_id": "good_list",
                },
                "ts": ts_ms + 100 + p,
            }
        )
    return out


def chunked(seq: Sequence[Any], size: int):
    for i in range(0, len(seq), size):
        yield seq[i : i + size]


def fetch_seed_metadata(cursor) -> Tuple[List[Tuple[int, int, str, float]], List[int], int]:
    cursor.execute("SELECT id, COALESCE(spu_id, 1), COALESCE(sku_name, 'SKU'), CAST(COALESCE(price, 99.00) AS DOUBLE) FROM sku_info")
    skus = [(int(r[0]), int(r[1]), str(r[2]), float(r[3])) for r in cursor.fetchall()] or DEFAULT_SKUS

    cursor.execute("SELECT id FROM base_province")
    provinces = [int(r[0]) for r in cursor.fetchall()] or DEFAULT_PROVINCES

    cursor.execute("SELECT COALESCE(MAX(id), 0) FROM user_info")
    max_uid = int(cursor.fetchone()[0] or 0)
    return skus, provinces, max_uid


def next_ids(cursor, tables: Sequence[str]) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for tbl in tables:
        cursor.execute(f"SELECT COALESCE(MAX(id), 0) FROM {tbl}")
        out[tbl] = int(cursor.fetchone()[0] or 0)
    return out


def trade_windows():
    rest = os.environ.get("FLINK_REST", "http://127.0.0.1:8081").rstrip("/")

    def get(path):
        with urllib.request.urlopen(rest + "/" + path, timeout=5) as resp:
            return json.load(resp)

    jobs = get("jobs/overview")["jobs"]
    result = {}
    for name in ("dws_trade_province_order_window", "dws_trade_sku_order_window"):
        job, = [j for j in jobs if j["name"] == name and j["state"] == "RUNNING"]
        path = "jobs/" + job["jid"]
        vertex, = [v for v in get(path)["vertices"] if "TumblingEventTimeWindows" in v["name"]]
        path += "/vertices/" + vertex["id"]
        sub, = get(path)["subtasks"]
        if sub["status"] != "RUNNING":
            raise ValueError("Trade window is restarting")
        metrics = get(path + "/subtasks/0/metrics?get=TumblingEventTimeWindows.numRecordsIn,"
                      "TumblingEventTimeWindows.numLateRecordsDropped")
        values = {m["id"].split(".")[-1]: int(m["value"]) for m in metrics}
        result[name] = (job["jid"], sub["attempt"], values["numRecordsIn"], values["numLateRecordsDropped"])
    return result


def committed_trade_offsets(groups):
    cmd = ["docker", "exec", "kafka1", "/opt/kafka/bin/kafka-consumer-groups.sh",
           "--bootstrap-server", "kafka1:29092", "--describe"]
    for group in groups:
        cmd.extend(["--group", group])
    out = subprocess.check_output(cmd, text=True, timeout=15)
    offsets = {group: {} for group in groups}
    for line in out.splitlines():
        cols = line.split()
        if len(cols) >= 6 and cols[0] in offsets and cols[1] == "dwd_trade_order_detail":
            if cols[5] != "0" or cols[3] != cols[4]:
                return None
            offsets[cols[0]][int(cols[2])] = int(cols[3])
    first = next(iter(offsets.values()))
    if set(first) == set(range(4)) and all(v == first for v in offsets.values()):
        return first
    return None


def wait_trade_windows(before, details):
    # A future-dated sentinel can overtake other partitions during CDC recovery.
    deadline = time.monotonic() + 160
    while time.monotonic() < deadline:
        try:
            current = trade_windows()
        except (OSError, ValueError, KeyError):
            time.sleep(2)
            continue
        reached = True
        for name, (jid, attempt, seen, late) in current.items():
            old_jid, old_attempt, base, old_late = before[name]
            if jid != old_jid:
                raise RuntimeError(f"Job changed during injection: {name}")
            # Subtask counters reset on restart. An isolated batch starts at a quiet checkpoint.
            if attempt != old_attempt:
                base = old_late = 0
            if late != old_late:
                raise RuntimeError(f"Late data: {name}, {before}, {current}")
            # Replayed keyed upserts emit a retraction and a replacement. Raw window
            # counts are a lower bound on progress, not a distinct-detail count.
            reached &= seen - base >= details
        if reached:
            offsets = committed_trade_offsets(current)
            if offsets is not None:
                print(f"[LoadGen] Both trade groups caught up before flush: {offsets}, windows={current}", flush=True)
                return
        time.sleep(2)
    raise TimeoutError("Trade windows did not catch up; no terminal order sent")


def main() -> None:
    args = parse_args()
    days, orders_per_day, logs_per_day = resolve_scale(args)
    rng = random.Random(args.seed)

    today = datetime.now(TZ_SHANGHAI).date()
    start_dt = (
        datetime.strptime(args.start_date, "%Y-%m-%d").date()
        if args.start_date
        else today - timedelta(days=days - 1)
    )
    dates = [(start_dt + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]
    if args.wait_trade_windows and not (args.emit_watermark_flush and args.target == "mysql"
                                        and args.time_mode == "realtime" and days == 1):
        raise ValueError("--wait-trade-windows requires single-day realtime MySQL with a terminal order")

    if args.dry_run:
        sample_events, sample_truth = generate_day_sessions(
            dates[-1], min(10, logs_per_day), [101, 102], DEFAULT_SKUS, DEFAULT_PROVINCES, rng, args.time_mode, args.max_jitter_sec
        )
        print(
            json.dumps(
                {
                    "mode": args.mode,
                    "time_mode": args.time_mode,
                    "dates": dates,
                    "orders_per_day": orders_per_day,
                    "logs_per_day": logs_per_day,
                    "target": args.target,
                    "log_output": args.log_output,
                    "sample_events": sample_events[:4],
                    "sample_log_truth": sample_truth,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    before_windows = trade_windows() if args.wait_trade_windows else None
    conn = None
    cur = None
    skus = DEFAULT_SKUS
    provinces = DEFAULT_PROVINCES
    id_state: Dict[str, int] = {}
    user_pool: List[int] = list(range(1, 51))

    if args.target in ("both", "mysql"):
        import pymysql

        conn = pymysql.connect(
            host=args.mysql_host,
            port=args.mysql_port,
            user=args.mysql_user,
            password=args.mysql_password,
            database=args.mysql_db,
            charset="utf8mb4",
            autocommit=False,
        )
        cur = conn.cursor()
        skus, provinces, max_uid = fetch_seed_metadata(cur)
        cur.execute("SELECT id FROM user_info")
        fetched_users = [int(r[0]) for r in cur.fetchall()]
        if fetched_users:
            user_pool = fetched_users
        id_state = next_ids(
            cur,
            [
                "user_info",
                "cart_info",
                "favor_info",
                "order_info",
                "order_detail",
                "order_status_log",
                "payment_info",
                "comment_info",
                "order_refund_info",
                "refund_payment",
            ],
        )
        id_state["user_info"] = max(id_state["user_info"], max_uid)

    kafka_producer = None
    if args.target in ("both", "log") and args.log_output == "kafka":
        from kafka import KafkaProducer

        kafka_producer = KafkaProducer(
            bootstrap_servers=[b.strip() for b in args.kafka_brokers.split(",") if b.strip()],
            value_serializer=lambda v: v.encode("utf-8"),
        )

    applog_dir = Path(args.applog_dir)
    if args.target in ("both", "log") and args.log_output == "file":
        applog_dir.mkdir(parents=True, exist_ok=True)

    batch_size = max(1, min(args.batch_size, int(args.qps) if args.qps > 0 else args.batch_size))
    overall_start = time.monotonic()
    expected_by_date: Dict[str, Dict[str, Any]] = {}

    try:
        for day_str in dates:
            day_start = time.monotonic()
            day_gmv = Decimal("0.00")
            day_order_details = 0
            day_cart_rows = 0
            day_new_users = 0
            prov_orders: Dict[str, int] = {}
            prov_amounts: Dict[str, Decimal] = {}
            cart_add_uids: Set[str] = set()

            if cur is not None and conn is not None:
                new_user_count = max(10, orders_per_day // 10)
                day_new_users = new_user_count
                user_rows = []
                for u_idx in range(new_user_count):
                    id_state["user_info"] += 1
                    uid = id_state["user_info"]
                    user_pool.append(uid)
                    ts_str, _ = make_day_timestamp(day_str, u_idx, new_user_count, rng, args.time_mode, args.max_jitter_sec)
                    phone = f"{rng.choice(PHONE_PREFIXES)}{uid % 100000000:08d}"
                    bday = f"{rng.randint(1975, 2004)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"
                    user_rows.append(
                        (
                            uid,
                            f"user_{uid}",
                            f"nick_{uid}",
                            "e10adc3949ba59abbe56e057f20f883e",
                            f"张{uid}",
                            phone,
                            f"user{uid}@example.com",
                            f"http://img.example.com/u/{uid}.png",
                            str(rng.randint(1, 4)),
                            bday,
                            rng.choice(["M", "F"]),
                            ts_str,
                            None,
                            "1",
                        )
                    )
                for ch in chunked(user_rows, batch_size):
                    cur.executemany(
                        "INSERT INTO user_info (id,login_name,nick_name,passwd,name,phone_num,email,head_img,"
                        "user_level,birthday,gender,create_time,operate_time,status) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        ch,
                    )
                conn.commit()

                upd_cnt = min(len(user_pool), max(5, new_user_count // 4))
                upd_rows = []
                for u_idx, uid in enumerate(rng.sample(user_pool, upd_cnt)):
                    ts_str, _ = make_day_timestamp(day_str, u_idx, upd_cnt, rng, args.time_mode, args.max_jitter_sec)
                    upd_rows.append((str(rng.randint(1, 5)), ts_str, uid))
                for ch in chunked(upd_rows, batch_size):
                    cur.executemany("UPDATE user_info SET user_level=%s, operate_time=%s WHERE id=%s", ch)
                conn.commit()

                order_rows: List[Tuple[Any, ...]] = []
                detail_rows: List[Tuple[Any, ...]] = []
                status_rows: List[Tuple[Any, ...]] = []
                pay_insert_rows: List[Tuple[Any, ...]] = []
                pay_update_rows: List[Tuple[Any, ...]] = []
                order_update_rows: List[Tuple[Any, ...]] = []
                comment_rows: List[Tuple[Any, ...]] = []
                cart_rows: List[Tuple[Any, ...]] = []
                favor_rows: List[Tuple[Any, ...]] = []
                refund_rows: List[Tuple[Any, ...]] = []
                refund_pay_rows: List[Tuple[Any, ...]] = []

                def flush_mysql_batches() -> None:
                    if cart_rows:
                        cur.executemany(
                            "INSERT INTO cart_info (id,user_id,sku_id,cart_price,sku_num,img_url,sku_name,"
                            "is_checked,create_time,operate_time,is_ordered,order_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            cart_rows,
                        )
                        cart_rows.clear()
                    if favor_rows:
                        cur.executemany(
                            "INSERT INTO favor_info (id,user_id,sku_id,spu_id,is_cancel,create_time,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                            favor_rows,
                        )
                        favor_rows.clear()
                    if order_rows:
                        cur.executemany(
                            "INSERT INTO order_info (id,consignee,consignee_tel,total_amount,order_status,user_id,"
                            "payment_way,delivery_address,order_comment,out_trade_no,trade_body,create_time,"
                            "operate_time,expire_time,process_status,tracking_no,parent_order_id,img_url,"
                            "province_id,activity_reduce_amount,coupon_reduce_amount,original_total_amount,"
                            "feight_fee,feight_fee_reduce,refundable_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            order_rows,
                        )
                        order_rows.clear()
                    if detail_rows:
                        cur.executemany(
                            "INSERT INTO order_detail (id,order_id,sku_id,sku_name,img_url,order_price,sku_num,"
                            "create_time,split_total_amount,split_activity_amount,split_coupon_amount,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            detail_rows,
                        )
                        detail_rows.clear()
                    if status_rows:
                        cur.executemany(
                            "INSERT INTO order_status_log (id,order_id,order_status,create_time,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s)",
                            status_rows,
                        )
                        status_rows.clear()
                    if pay_insert_rows:
                        cur.executemany(
                            "INSERT INTO payment_info (id,out_trade_no,order_id,user_id,payment_type,trade_no,"
                            "total_amount,subject,payment_status,create_time,callback_time,callback_content,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            pay_insert_rows,
                        )
                        pay_insert_rows.clear()
                    conn.commit()
                    if pay_update_rows:
                        cur.executemany(
                            "UPDATE payment_info SET payment_status=%s,callback_time=%s,callback_content=%s,"
                            "operate_time=%s WHERE id=%s",
                            pay_update_rows,
                        )
                        pay_update_rows.clear()
                    if order_update_rows:
                        cur.executemany(
                            "UPDATE order_info SET order_status=%s,process_status=%s,operate_time=%s WHERE id=%s",
                            order_update_rows,
                        )
                        order_update_rows.clear()
                    if comment_rows:
                        cur.executemany(
                            "INSERT INTO comment_info (id,user_id,nick_name,head_img,sku_id,spu_id,order_id,"
                            "appraise,comment_txt,create_time,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            comment_rows,
                        )
                        comment_rows.clear()
                    if refund_rows:
                        cur.executemany(
                            "INSERT INTO order_refund_info (id,user_id,order_id,sku_id,refund_type,refund_num,"
                            "refund_amount,refund_reason_type,refund_reason_txt,refund_status,create_time,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            refund_rows,
                        )
                        refund_rows.clear()
                    if refund_pay_rows:
                        cur.executemany(
                            "INSERT INTO refund_payment (id,out_trade_no,order_id,sku_id,payment_type,trade_no,"
                            "total_amount,subject,refund_status,create_time,callback_time,callback_content,operate_time) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            refund_pay_rows,
                        )
                        refund_pay_rows.clear()
                    conn.commit()

                for idx in range(orders_per_day):
                    uid = rng.choice(user_pool)
                    province_id = rng.choice(provinces)
                    id_state["order_info"] += 1
                    oid = id_state["order_info"]

                    create_str, _ = make_day_timestamp(
                        day_str, idx, orders_per_day, rng, args.time_mode, args.max_jitter_sec
                    )
                    create_dt = datetime.strptime(create_str, "%Y-%m-%d %H:%M:%S")
                    op_delta = rng.randint(1, 5) if args.time_mode == "realtime" else rng.randint(5, 300)
                    op_dt = min(
                        datetime.strptime(day_str, "%Y-%m-%d") + timedelta(seconds=86399),
                        create_dt + timedelta(seconds=op_delta),
                    )
                    op_str = op_dt.strftime("%Y-%m-%d %H:%M:%S")
                    expire_str = (create_dt + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
                    refund_exp_str = (create_dt + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")

                    line_count = 1 if rng.random() < 0.7 else 2
                    chosen_skus = rng.sample(skus, min(line_count, len(skus)))
                    orig_sum = Decimal("0.00")
                    act_sum = Decimal("0.00")
                    cou_sum = Decimal("0.00")
                    total_sum = Decimal("0.00")
                    first_sku = chosen_skus[0]

                    for sku_id, spu_id, sku_name, sku_price in chosen_skus:
                        qty = rng.randint(1, 3)
                        unit_price = to_money(sku_price)
                        line_orig = (unit_price * qty).quantize(CENT, rounding=ROUND_HALF_UP)
                        line_act = (
                            min(Decimal("20.00"), (line_orig * Decimal("0.05"))).quantize(CENT, rounding=ROUND_HALF_UP)
                            if rng.random() < 0.25
                            else Decimal("0.00")
                        )
                        line_cou = (
                            min(Decimal("30.00"), (line_orig * Decimal("0.05"))).quantize(CENT, rounding=ROUND_HALF_UP)
                            if rng.random() < 0.20
                            else Decimal("0.00")
                        )
                        line_split = (line_orig - line_act - line_cou).quantize(CENT, rounding=ROUND_HALF_UP)

                        id_state["order_detail"] += 1
                        detail_rows.append(
                            (
                                id_state["order_detail"],
                                oid,
                                sku_id,
                                sku_name,
                                f"http://img.example.com/sku/{sku_id}.jpg",
                                f"{unit_price:.2f}",
                                qty,
                                create_str,
                                f"{line_split:.2f}",
                                f"{line_act:.2f}",
                                f"{line_cou:.2f}",
                                None,
                            )
                        )
                        day_order_details += 1
                        orig_sum += line_orig
                        act_sum += line_act
                        cou_sum += line_cou
                        total_sum += line_split

                    total_sum = total_sum.quantize(CENT, rounding=ROUND_HALF_UP)
                    day_gmv += total_sum
                    pid_key = str(province_id)
                    prov_orders[pid_key] = prov_orders.get(pid_key, 0) + 1
                    prov_amounts[pid_key] = prov_amounts.get(pid_key, Decimal("0.00")) + total_sum

                    out_trade_no = f"OTN{day_str.replace('-', '')}{oid:010d}"
                    pay_way = rng.choice(PAYMENT_WAYS)

                    order_rows.append(
                        (
                            oid,
                            f"收货人{uid}",
                            f"138{uid % 100000000:08d}",
                            f"{total_sum:.2f}",
                            "1001",
                            uid,
                            pay_way,
                            f"示例地址{province_id}",
                            "benchmark order",
                            out_trade_no,
                            first_sku[2],
                            create_str,
                            None,
                            expire_str,
                            "1001",
                            None,
                            None,
                            f"http://img.example.com/sku/{first_sku[0]}.jpg",
                            province_id,
                            f"{act_sum:.2f}",
                            f"{cou_sum:.2f}",
                            f"{orig_sum:.2f}",
                            "0.00",
                            "0.00",
                            refund_exp_str,
                        )
                    )

                    id_state["order_status_log"] += 1
                    status_rows.append((id_state["order_status_log"], oid, "1001", create_str, create_str))

                    if rng.random() < 0.60:
                        id_state["cart_info"] += 1
                        day_cart_rows += 1
                        cart_add_uids.add(str(uid))
                        cart_rows.append(
                            (
                                id_state["cart_info"],
                                str(uid),
                                first_sku[0],
                                f"{to_money(first_sku[3]):.2f}",
                                1,
                                f"http://img.example.com/sku/{first_sku[0]}.jpg",
                                first_sku[2],
                                1,
                                create_str,
                                op_str,
                                1,
                                create_str,
                            )
                        )
                    if rng.random() < 0.30:
                        id_state["favor_info"] += 1
                        favor_rows.append(
                            (id_state["favor_info"], uid, first_sku[0], first_sku[1], "0", create_str, create_str)
                        )

                    outcome = rng.random()
                    if outcome < 0.85:
                        id_state["payment_info"] += 1
                        pid = id_state["payment_info"]
                        pay_insert_rows.append(
                            (
                                pid,
                                out_trade_no,
                                oid,
                                uid,
                                pay_way,
                                f"TR{pid:012d}",
                                f"{total_sum:.2f}",
                                first_sku[2],
                                "1601",
                                create_str,
                                None,
                                None,
                                None,
                            )
                        )
                        pay_update_rows.append(("1602", op_str, "ok", op_str, pid))
                        order_update_rows.append(("1002", "1002", op_str, oid))
                        id_state["order_status_log"] += 1
                        status_rows.append((id_state["order_status_log"], oid, "1002", op_str, op_str))

                        if rng.random() < 0.60:
                            id_state["order_status_log"] += 1
                            status_rows.append((id_state["order_status_log"], oid, "1004", op_str, op_str))
                        if rng.random() < 0.08:
                            id_state["comment_info"] += 1
                            comment_rows.append(
                                (
                                    id_state["comment_info"],
                                    uid,
                                    f"nick_{uid}",
                                    None,
                                    first_sku[0],
                                    first_sku[1],
                                    oid,
                                    rng.choice(APPRAISES),
                                    "商品质量不错，物流很快",
                                    op_str,
                                    op_str,
                                )
                            )
                        elif rng.random() < 0.02:
                            id_state["order_refund_info"] += 1
                            refund_rows.append(
                                (
                                    id_state["order_refund_info"],
                                    uid,
                                    oid,
                                    first_sku[0],
                                    "1501",
                                    1,
                                    f"{total_sum:.2f}",
                                    "1301",
                                    "尺码不合适",
                                    "0705",
                                    op_str,
                                    op_str,
                                )
                            )
                            id_state["refund_payment"] += 1
                            refund_pay_rows.append(
                                (
                                    id_state["refund_payment"],
                                    out_trade_no,
                                    oid,
                                    first_sku[0],
                                    pay_way,
                                    f"RF{id_state['refund_payment']:012d}",
                                    f"{total_sum:.2f}",
                                    first_sku[2],
                                    "1602",
                                    op_str,
                                    op_str,
                                    "refund ok",
                                    op_str,
                                )
                            )
                    elif outcome < 0.95:
                        order_update_rows.append(("1003", "1003", op_str, oid))
                        id_state["order_status_log"] += 1
                        status_rows.append((id_state["order_status_log"], oid, "1003", op_str, op_str))

                    if (idx + 1) % batch_size == 0:
                        flush_mysql_batches()
                        if (idx + 1) % 10000 == 0:
                            print(f"[LoadGen] committed orders={idx + 1} elapsed={time.monotonic()-day_start:.2f}s",
                                  flush=True)
                        if args.qps > 0:
                            time.sleep(batch_size / args.qps)

                flush_mysql_batches()

            mysql_elapsed = time.monotonic() - day_start
            log_truth: Dict[str, Any] = {
                "channel": {},
                "home_uv": 0,
                "good_detail_uv": 0,
                "login_uu": 0,
                "keyword_events": 0,
            }
            if args.target in ("both", "log"):
                log_file = applog_dir / f"app-{day_str}.log" if args.log_output == "file" else None
                fh = log_file.open("a", encoding="utf-8", newline="\n") if log_file else None
                try:
                    buf: List[str] = []
                    emitted = 0

                    def write_event(ev):
                        nonlocal emitted
                        line = json.dumps(ev, ensure_ascii=False)
                        emitted += 1
                        if emitted % 100000 == 0:
                            print(f"[LoadGen] log events incl starts={emitted}", flush=True)
                        if kafka_producer is not None:
                            kafka_producer.send(args.log_topic, value=line)
                        else:
                            buf.append(line)
                            if len(buf) >= batch_size and fh is not None:
                                fh.write("\n".join(buf) + "\n")
                                fh.flush()
                                buf.clear()
                                if args.qps > 0:
                                    time.sleep(batch_size / args.qps)

                    _, log_truth = generate_day_sessions(
                        day_str, logs_per_day, user_pool, skus, provinces, rng,
                        args.time_mode, args.max_jitter_sec, emit=write_event,
                    )
                    if buf and fh is not None:
                        fh.write("\n".join(buf) + "\n")
                        fh.flush()
                    if kafka_producer is not None:
                        kafka_producer.flush()
                finally:
                    if fh is not None:
                        fh.close()

            expected_by_date[day_str] = {
                "order_count": orders_per_day if args.target in ("both", "mysql") else 0,
                "order_detail_count": day_order_details,
                "cart_row_count": day_cart_rows,
                "total_gmv": f"{day_gmv:.2f}",
                "cart_add_uu": len(cart_add_uids),
                "province": {
                    pid: {
                        "order_count": prov_orders[pid],
                        "order_amount": f"{prov_amounts[pid]:.2f}",
                    }
                    for pid in sorted(prov_orders.keys(), key=lambda x: int(x) if x.isdigit() else 999)
                },
                "channel": log_truth["channel"],
                "home_uv": log_truth["home_uv"],
                "good_detail_uv": log_truth["good_detail_uv"],
                "login_uu": log_truth["login_uu"],
                "keyword_events": log_truth["keyword_events"],
            }

            day_elapsed = time.monotonic() - day_start
            print(
                f"[LoadGen] dt={day_str} new_users={day_new_users} orders={orders_per_day} "
                f"order_details={day_order_details} gmv={day_gmv:.2f} logs={logs_per_day} "
                f"mysql={mysql_elapsed:.2f}s logs_elapsed={day_elapsed-mysql_elapsed:.2f}s elapsed={day_elapsed:.2f}s"
            )

        flush_date: Optional[str] = None
        if args.emit_watermark_flush and dates:
            last_day = datetime.strptime(dates[-1], "%Y-%m-%d").date()
            flush_date = (last_day + timedelta(days=1)).strftime("%Y-%m-%d")
            flush_dt_str = f"{flush_date} 00:01:00"
            if args.target in ("both", "log"):
                flush_events = build_watermark_flush_events(flush_date)
                if kafka_producer is not None:
                    for ev in flush_events:
                        kafka_producer.send(args.log_topic, value=json.dumps(ev, ensure_ascii=False))
                    kafka_producer.flush()
                else:
                    flush_file = applog_dir / f"app-{flush_date}.log"
                    with flush_file.open("a", encoding="utf-8", newline="\n") as fh:
                        for ev in flush_events:
                            fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
                        fh.flush()
            if cur is not None and conn is not None:
                if before_windows is not None:
                    wait_trade_windows(before_windows, expected_by_date[dates[-1]]["order_detail_count"])
                id_state["order_info"] += 1
                flush_oid = id_state["order_info"]
                id_state["order_detail"] += 1
                flush_did = id_state["order_detail"]
                flush_uid = user_pool[0]
                flush_sku = skus[0]
                flush_price = to_money(flush_sku[3])
                flush_otn = f"OTN{flush_date.replace('-', '')}{flush_oid:010d}"
                flush_exp = f"{(last_day + timedelta(days=31)).strftime('%Y-%m-%d')} 00:01:00"
                cur.execute(
                    "INSERT INTO order_info (id,consignee,consignee_tel,total_amount,order_status,user_id,"
                    "payment_way,delivery_address,order_comment,out_trade_no,trade_body,create_time,"
                    "operate_time,expire_time,process_status,tracking_no,parent_order_id,img_url,"
                    "province_id,activity_reduce_amount,coupon_reduce_amount,original_total_amount,"
                    "feight_fee,feight_fee_reduce,refundable_time) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (
                        flush_oid,
                        "watermark_flush",
                        "13800000000",
                        f"{flush_price:.2f}",
                        "1001",
                        flush_uid,
                        "1101",
                        "flush",
                        "watermark flush",
                        flush_otn,
                        flush_sku[2],
                        flush_dt_str,
                        None,
                        flush_dt_str,
                        "1001",
                        None,
                        None,
                        f"http://img.example.com/sku/{flush_sku[0]}.jpg",
                        provinces[0],
                        "0.00",
                        "0.00",
                        f"{flush_price:.2f}",
                        "0.00",
                        "0.00",
                        flush_exp,
                    ),
                )
                cur.execute(
                    "INSERT INTO order_detail (id,order_id,sku_id,sku_name,img_url,order_price,sku_num,"
                    "create_time,split_total_amount,split_activity_amount,split_coupon_amount,operate_time) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (
                        flush_did,
                        flush_oid,
                        flush_sku[0],
                        flush_sku[2],
                        f"http://img.example.com/sku/{flush_sku[0]}.jpg",
                        f"{flush_price:.2f}",
                        1,
                        flush_dt_str,
                        f"{flush_price:.2f}",
                        "0.00",
                        "0.00",
                        None,
                    ),
                )
                conn.commit()
            print(f"[LoadGen] Emitted watermark flush events for next_day={flush_date}")

        if args.expected_output:
            manifest = {
                "seed": args.seed,
                "mode": args.mode,
                "time_mode": args.time_mode,
                "target": args.target,
                "dates": dates,
                "watermark_flush_date": flush_date,
                "by_date": expected_by_date,
            }
            out_path = Path(args.expected_output)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(f"[LoadGen] Wrote ground-truth manifest: {out_path}")

        total_elapsed = time.monotonic() - overall_start
        print(f"[LoadGen] COMPLETED days={days} total_elapsed={total_elapsed:.2f}s")
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()
        if kafka_producer is not None:
            kafka_producer.close()


if __name__ == "__main__":
    main()
