# Route 1 Cloud Acceptance Contract

## 1. Frozen Component Version Baseline

| Component | Configured Version / Tag | Notes |
| --- | --- | --- |
| Apache Flink / Flink CDC | `1.19.1` / `3.2.1` | Built with Java 8 (`maven:3.8.8-eclipse-temurin-8`) |
| Flink Kafka / HBase / Doris Connectors | `3.2.0-1.19` / `4.0.0-1.19` / `25.0.0` | Packaged per job with `realtime-common` as `provided` |
| Apache Kafka | `apache/kafka:3.8.0` (KRaft, 3 brokers) | `transaction.max.timeout.ms=900000`, `min.insync.replicas=2` |
| Apache Doris | `apache/doris:fe-2.1.7` + `be-2.1.7` (1 FE + 3 BE) | Requires x86_64 AVX2, `replication_num=3` |
| Hadoop / Hive / Spark | `3.3.6` / `3.1.3` / `3.5.3` | Hive uses `mapreduce.framework.name=local`; Spark uses Standalone |
| Apache SeaTunnel | `2.3.11` binary on Temurin 8 | Zeta `-m local` (`jdbc`, `file-hadoop`, `kafka` plugins) |
| MySQL / HBase / Redis / Vector | `8.0.31` / `2.4.11` / `7.2.7-alpine` / `0.42.0-alpine` | `RedisUtil` fixed; cache uses DB `2` |
| Monitoring & BI | Prometheus `v2.54.1`, Grafana `11.2.0`, Superset `4.1.1` | Core correctness passes before BI review |

## 2. Layer-by-Layer Delivery Semantics

- **ODS (`OdsCdcToKafka` -> `topic_db`)**: Flink CDC 3.2.1 snapshot + binlog with `CheckpointingMode.EXACTLY_ONCE`, Kafka `DeliveryGuarantee.EXACTLY_ONCE`, unique `server-id` (`5401-5410`), and deterministic `txIdPrefix`.
- **DIM (`DimApp` -> HBase + Redis invalidation)**: Config CDC (`5421-5430`) parallel=1 + Kafka `read_committed` consumer -> HBase put/delete + Redis `DEL` on update/delete.
- **DWD DataStream (`DwdBaseLog`)**: Kafka `read_committed` source -> Kafka `DeliveryGuarantee.EXACTLY_ONCE` sinks with distinct per-topic `txIdPrefix`.
- **DWD SQL (`DwdTradeOrderDetail`, etc.)**: Kafka `read_committed` sources -> `upsert-kafka` keyed sinks (Flink 1.19 `upsert-kafka` provides at-least-once keyed upserts; downstream DWS jobs deduplicate by primary key in keyed state).
- **DWS -> Doris**: All 7 DWS jobs enable `2PC` Stream Load with deterministic `labelPrefix` (`<prefix>_<table>`) and `AGGREGATE KEY` `REPLACE` tables.
- **Startup & Ready Ordering**: `submit_all_jobs.sh all` starts all 17 downstream jobs (`DIM`, `DWD`, `DWS`) and verifies `RUNNING` state before starting `OdsCdcToKafka` snapshot.

## 3. Time & Timezone Contract

- Unified timezone across Java (`DateFormatUtil.SHANGHAI_ZONE`), Flink SQL (`tableEnv.getConfig().setLocalTimeZone`), MySQL, Spark, Hive, SeaTunnel (`UTC+8`), and Python scripts: **`Asia/Shanghai` (`UTC+08:00`)**.
- **Trade DWS (`DwsTradeProvinceOrderWindow`, `DwsTradeSkuOrderWindow`)**: Event time uses order `create_time` (fallback `ts * 1000`) with `TumblingEventTimeWindows(10s)` and `BoundedOutOfOrderness(5s)` + `withIdleness(15s)`.
- **Cart Add UV DWS (`DwsTradeCartAddUuWindow`)**: DWD uses `create_time` for inserts and `operate_time` for updates, falling back to the CDC timestamp. `--check-all-dws` requires rows on `--date` for all seven tables, without counting ingestion-day rows.
- **Traffic DWS**: Event time uses log `ts` (ms) with `TumblingEventTimeWindows(10s)` and `BoundedOutOfOrderness(5s)` + `withIdleness(15s)`.
- **SeaTunnel Kafka -> HDFS Archive**: Idempotent per `${do_date}`; routes `topic_log` by log `ts` (`UTC+8`) date and `topic_db` by `COALESCE(operate_time, create_time, ts)` (`UTC+8`) date, reading `read_committed` messages and writing deterministic `${do_date}` partitions.

## 4. Metric Definitions for Batch vs Stream Reconciliation

1. **Order Count (`recent_days=1`)**: Distinct `order_id` placed on `${dt}` (`order_info` / `order_detail` `insert` events; includes all orders created on `${dt}`, consistent between `dwd_trade_order_detail_inc` and `DwdTradeOrderDetail`).
2. **Total & Province GMV**: Sum of `split_total_amount` (`DECIMAL(16,2)`) over `order_detail` `insert` events on `${dt}`.
3. **Channel UV (`recent_days=1`)**: Distinct `mid` per `(channel, dt)`. Both `ads_traffic_stats_by_channel` and `DwsTrafficVcChArIsNewPageViewWindow` deduplicate per `(mid, ch)` per day.
4. **Channel SV (`recent_days=1`)**: Session count per `(channel, dt)` (events without `last_page_id` in realtime; distinct session tuples in offline `dws_traffic_session_page_view_1d`).
5. **Home / Good Detail UV**: Distinct `mid` visiting `page_id='home'` / `page_id='good_detail'` on `${dt}`.

## 5. Benchmark & Fault-Tolerance Boundaries

- **Offline Engine Comparison**: Compares Hive 3.1.3 (`mapreduce.framework.name=local`) against Spark 3.5.3 (`Standalone` master + worker) under the exact same single-host resource budget. Results reflect this configured deployment, not symmetric multi-node YARN vs Spark execution.
- **Fault Scope**: All containers run on one cloud VM. Test a process crash (`docker kill` / `docker start` on `flink-taskmanager2`), not host HA. On 2026-12-17 the live cluster had 10 slots per TM, not the Compose default of 20. With parallelism 1, 18 jobs cannot fit on the surviving 10-slot TM. Measure from kill through restart and fresh checkpoints on all 18 original jobs. Require new execution attempts for jobs on the killed TM. Check the order and GMV deltas against the generator, not a per-record proof of exactly-once delivery.
- **Historical load**: A day compressed into seconds can exceed the 5-second out-of-order bound when four Kafka partitions merge. A successful checkpoint cannot recover records discarded as late. Record the first-pass result separately. For a closed, quiescent day, `tools/replay_dws.py` can replay retained DWD records from an ingestion timestamp into an isolated database with fresh consumer groups, `read_committed`, 2PC and no periodic watermarks. End-of-input or a verified drain closes the windows. The keyword metric is tested for nonempty results only.
- **Publishing a repair**: `--publish` is opt-in. Require the original manifest, correct ingestion interval, no further writes to the target day, and a validated replay before replacement. Backups and replacements are per table, not a seven-table transaction. In case of partial failure stop, inspect `before_*` tables in the logged replay database and reconcile before any retry. A recovered benchmark must never be presented as a successful first pass.
- **Timing**: The SQL CSVs include per-file CLI/JVM startup and checks. The ADS idempotency snapshot covers only the one-day province row count and GMV. Load-generator elapsed time does not measure end-to-end throughput, latency or sustained capacity.
- **Chaos terminal event**: For this isolated, four-partition test, the two DWS trade windows must see at least the expected number of detail inputs, with no increase in late drops. Both consumer groups must commit matching end offsets on all four partitions before the generator sends a next-day order. A keyed replay may cause extra inputs and compensating retractions. The barrier is a readiness check; the independent post-crash order and GMV delta remains mandatory.

## 6. Accelerated Scale Runs

- This is an **additional** workload after the normal Gate 3. It does not replace smoke, retroactively change a failed run, or test continuous low-latency service. The seven DWS jobs must be submitted explicitly with `DWS_OUT_OF_ORDER_SECONDS=86400` (normal default 5). A 10 s event-time window is not a 10 s delivery promise.
- Use a quiet test installation with one subtask per vertex and four Kafka partitions. Each run needs an unused simulated day D after the previous marker. The generator issues MySQL changes and then streams session records to Vector. The PV count excludes starts. Source checks require orders and details to match the manifest to the cent.
- Without replay, all seven DWS Kafka source counters must increase by exactly their respective input counts (two detail consumers, one cart consumer and four page consumers). Refuse a replaced job, changed DWS attempt, extra input, or new late drop. After reaching the expected counts, require new completed checkpoints and all four committed offsets to cover each last consumed record. Transaction markers need not be business messages.
- Only then issue one order/detail pair, one cart and eight pages at D+2 00:01 in Shanghai. These markers are not business-day data. Earlier issuance can permanently close windows before other partitions catch up. Store the marker date separately in `closed.json`; the unmodified generator manifest describes only the workload.
- `visible_s` includes generator startup, writes, catch-up, barrier, marker, commits, polling and any verification interruption. It ends at the first observed successful query, not the first possible visibility instant. It is neither sustained throughput nor per-event latency. Counters and sampled peaks describe the sampled intervals only. Kafka `records-lag-max` is a rolling maximum, not a terminal backlog.
- For the million-order day only, also run Zeta archive, ODS checks, both 51-query pipelines, idempotency snapshot, export and zero-tolerance reconciliation. Recount committed Kafka records through the captured boundaries to account for date and table exclusions. Check channel PV against the final offline DWS session partition, not the rounded page average in MySQL ADS. Cart/login users and SKU GMV are generator vs Doris checks. Keyword rows must exist but token counts are not independently reconciled. A `VISIBLE` transaction per table during the close interval is evidence of 2PC use, not an exactly-once proof across all sinks.
