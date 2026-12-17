# 系统架构与分层设计

本文档说明 GMall 批流一体数仓的数据分层、组件职责、一致性保障机制以及单机/多机并行度配置策略。

---

## 1. 组件矩阵（31 容器集群）

所有容器部署在自定义网桥 `warehouse-net`（避免默认网络名含下划线导致 Java `URI` 解析异常），按功能拆分为 4 个 Docker Compose Profile：`offline`、`realtime`、`viz`、`monitor`。

| 分层 | 组件与版本 | 节点布局 | 核心职责 |
| :--- | :--- | :--- | :--- |
| **数据源与采集** | MySQL `8.0.31`、Vector `0.42.0` | 单节点 MySQL（`ROW/FULL` Binlog）+ Vector | 承载业务库与用户行为日志，分别由 Flink CDC 与 Vector 写入 Kafka |
| **消息总线** | Apache Kafka `3.8.0` (KRaft) | 3 Broker，19 个 Topic（4 分区 / 3 副本） | 解耦采集、实时计算与离线归档；全链路开启 `read_committed` |
| **实时计算** | Apache Flink `1.19.1` | 1 JobManager + 2 TaskManager | 运行 18 个常驻实时作业（1 ODS + 1 DIM + 9 DWD + 7 DWS） |
| **维表与缓存** | HBase `2.4.11`、ZooKeeper `3.7.1`、Redis `7.2.7` | 单容器 Master+RS（`dfs.replication=2`） | 存储实时维表并通过旁路缓存 + 异步 I/O 加速 DWS 维表关联 |
| **实时数仓存储** | Apache Doris `2.1.7` | 1 FE + 3 BE（要求 x86_64 + AVX2） | 承接 7 张 DWS 实时汇总表（2PC Stream Load）与毫秒级 OLAP 查询 |
| **离线同步与存储** | SeaTunnel `2.3.11` (Zeta)、Hadoop `3.3.6` | SeaTunnel CLI + 1 NameNode + 2 DataNode | Kafka → HDFS 按业务日归档、MySQL 全量导入与 ADS 报表导出 |
| **离线计算** | Apache Hive `3.1.3`、Apache Spark `3.5.3` | Metastore + HS2；Spark Master + Worker | 共享同一套 MySQL Metastore 与 51 份数仓 SQL，支持双引擎切换 |
| **可视化与监控** | Realtime Publisher、Superset `4.1.1`、Prometheus `2.54.1`、Grafana `11.2.0` | Spring Boot + ECharts + 4 Exporters | 实时大屏、离线 BI 看板与 12 目标全链路监控 |

---

## 2. 数仓分层与作业清单

### 2.1 实时数仓（18 个 Flink 作业）

为防止冷启动漏数，提交脚本 `scripts/submit_all_jobs.sh all` 采用**反序启动策略**：先启动 17 个下游作业（DIM / DWD / DWS），最后再启动源头采集作业 `OdsCdcToKafka`。

| 层级 | 作业数 | 代表作业与核心逻辑 |
| :--- | :---: | :--- |
| **ODS** | 1 | `OdsCdcToKafka`：Flink CDC 3.2.1 捕获 `gmall` 全库 Binlog 写入 `topic_db`（独立 `server-id` 段 `5401-5410`） |
| **DIM** | 1 | `DimApp`：消费配置表广播流，动态建表并将维表变更实时写入 HBase `realtime_warehouse` 命名空间 |
| **DWD** | 9 | `DwdBaseLog`（日志分流）、`DwdBaseDb`（动态分流）、`DwdTradeOrderDetail`（订单明细关联与撤回流）、`DwdTradeOrderPaySucDetail`、`DwdTradeOrderCancelDetail`、`DwdTradeCartAdd`、`DwdTradeOrderRefund`、`DwdTradeRefundPaySucDetail`、`DwdInteractionCommentInfo` |
| **DWS** | 7 | 7 个 10 秒滚动窗口聚合作业写入 Doris：`dws_trade_province_order_window`、`dws_trade_sku_order_window`、`dws_trade_cart_add_uu_window`、`dws_traffic_vc_ch_ar_is_new_page_view_window`、`dws_traffic_home_detail_page_view_window`、`dws_traffic_source_keyword_page_view_window`、`dws_user_user_login_window` |

### 2.2 离线数仓（51 份 SQL）

通过 `gmall-offline-data-warehouse/bin/lib/common.sh` 统一封装 `SQL_ENGINE=hive|spark` 调度接口，同一套 SQL 在两个引擎下共用相同的输入分区与质量校验：

| 层级 | SQL 数量 | 核心设计要点 |
| :--- | :---: | :--- |
| **DIM** | 7 | 含 `dim_user_zip` 拉链表：使用 `_stage_dim_user_zip` 过渡表计算开链/闭链，并开启 `spark.sql.sources.partitionOverwriteMode=dynamic` 保护历史分区 |
| **DWD** | 10 | 交易下单/支付/取消/退单/加购/收藏/评价/页面日志等事实明细表，统一东八区时间与类型转换 |
| **DWS** | 13 | 按 1d / nd / td 周期轻度汇总（用户会话、商品交易、省份交易等） |
| **ADS** | 16 | 16 张报表表采用 `_stage_` 过渡表 + `WHERE dt <> '${hivevar:dt}'` 剔除当日旧数据后覆写，兼顾 Spark 3.5 同路径读写限制与重跑幂等 |
| **DQ 稽核** | 5 | 覆盖 9 项零容忍异常检查（DWD 主键空值/重复/负金额 5 项 + 拉链表空 ID/重复生效/区间倒挂/时间重叠 4 项）与 ODS→DWD→DWS→ADS 四层单量/GMV 对账 |

---

## 3. 一致性与批流口径对齐机制

1. **端到端 Kafka EOS & Doris 2PC**：
   - 实时 DWD/DWS 消费 Kafka 统一设置 `isolation.level=read_committed`，写入 Kafka 使用 `DeliveryGuarantee.EXACTLY_ONCE`（事务超时 `600,000 ms` ≤ Broker `transaction.max.timeout.ms=900,000 ms`）。
   - Doris Sink 启用 2PC Stream Load（预提交在 Checkpoint 完成时提交并发布为 `VISIBLE` 事务），配合非破坏性 `schema_init.sql`（无 `DROP TABLE`）避免误清数据。
2. **统一时间语义与指标口径**：
   - 固定时区 `Asia/Shanghai`；日常实时流默认 `BoundedOutOfOrderness(5s)` + `withIdleness(15s)`。
   - 交易 DWS 统一使用订单业务时间 `create_time` 配合撤回流（`_retract`）抵消更新；流量渠道 UV 按 `(mid, ch)` 去重与离线 ADS 保持严格一致。
   - SeaTunnel Zeta 归档从 Kafka `read_committed` 消费，按 `Asia/Shanghai` 业务日（数据库主题按 `operate_time` → `create_time` → `ts` 优先级）过滤落盘至 HDFS。

---

## 4. 并行度与资源配置策略

代码中已移除早期的硬编码 `setParallelism(4)`，全部作业收敛为可配置参数 `JOB_PARALLELISM`（通过 `--parallelism <N>` 传入）：

- **单机 31 容器仿真（默认 `--parallelism 1`）**：
  - 18 个 Flink 作业全开 `p=4` 需要 `72` 个 Task Slots 以及 4 倍的 Kafka 事务连接、Doris 2PC 缓冲和状态内存，在单机 64 GiB 同机混部 31 容器的场景下会与 Doris 3 BE / Kafka / HDFS 产生严重内存与单盘 I/O 争抢。
  - 在 16C64G 单机百万单压测中，`p=1` 下两个 TM（各 10 槽 / 19 GiB）堆占用峰值已达 `95.46%`，且主机瓶颈在单块共享云盘写入（`132.73 MiB/s`、`I/O Wait 32.89%`）。因此单机全栈验证默认使用 `p=1`。
- **多机集群或热点作业扩容（`--parallelism 4+`）**：
  - 在独立多节点部署或针对高吞吐链路（如 `DwdBaseLog`、`DwdTradeOrderDetail`、`DwsTrafficVcChArIsNewPageViewWindow`）压测时，可直接传入 `--parallelism 4`（对齐 Kafka 4 分区）并按需扩充 TaskManager 数量与独立存储卷。
