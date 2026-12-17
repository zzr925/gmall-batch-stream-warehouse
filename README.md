# GMall Batch & Stream Data Warehouse

基于 **Flink 1.19 · Doris 2.1 · Kafka 3.8 · SeaTunnel 2.3 · Spark 3.5 · Hive 3.1 · HBase 2.4** 构建的电商批流一体数仓工程，配套 31 容器 Docker Compose 仿真环境、同源造数工具、批流零容差对账框架与 Prometheus + Grafana 全链路监控。

---

## 核心特性

- **批流同源 Lambda 架构**：同一套业务库（MySQL Binlog）与行为日志（Vector）进入 3 节点 Kafka，分别驱动 Flink 实时计算（18 个常驻作业）与 SeaTunnel + Hive/Spark 离线数仓，实现指标口径统一与端到端对账。
- **实时数仓 EOS & 2PC**：全链路采用 Flink 1.19.1 + Flink CDC 3.2.1 + Kafka `EXACTLY_ONCE` (`read_committed`) + Apache Doris 2.1.7 2PC Stream Load，HBase 2.4.11 + Redis 旁路维表关联，作业并行度支持通过 `JOB_PARALLELISM` / `--parallelism` 按环境动态调整。
- **离线双引擎可切换**：同一套 51 份数仓 SQL（ODS → DIM → DWD → DWS → ADS + 5 份质量稽核）支持通过 `SQL_ENGINE=hive|spark` 在 **Hive 3.1.3** 与 **Spark SQL 3.5.3** 之间无缝切换，内置 `_stage_` 过渡表与 `dt <>` 重跑幂等机制。
- **数据同步现代化**：使用 **Apache SeaTunnel 2.3.11 (Zeta)** 替代旧同步链路，通过两级 SQL 按 `Asia/Shanghai` 业务日将 Kafka 归档至 HDFS 并导出 MySQL 报表表，支持基于 `read_committed` 的独立位点审计。
- **确定性压测与自动化对账**：内置固定种子同源数据生成器（`load_generator.py`）、三方零容差对账工具（`reconcile_batch_stream.py`）、有界回放工具（`replay_dws.py`）与 TaskManager 故障注入脚本（`run_chaos_test.sh`）。
- **开箱即用的容器化集群与监控**：31 个服务容器编排在独立网桥 `warehouse-net` 中，开箱集成实时大屏（Spring Boot + ECharts）、Superset BI 以及覆盖 12 个采集目标的 Prometheus + Grafana 监控栈。

---

## 系统架构

```mermaid
flowchart LR
    subgraph SRC["Data Sources"]
        GEN["Load Generator\nDeterministic Seed"]
        MYSQL["MySQL 8.0.31\nBinlog ROW + FULL"]
        LOG["App Log Files\nJSON Events"]
        GEN --> MYSQL
        GEN --> LOG
    end

    subgraph ING["Ingestion & Bus"]
        CDC["Flink CDC 3.2.1\nOdsCdcToKafka"]
        VEC["Vector 0.42.0\nLog Shipper"]
        KAFKA["Kafka 3.8.0 (3 Nodes)\n19 Topics / read_committed"]
        MYSQL --> CDC --> KAFKA
        LOG --> VEC --> KAFKA
    end

    subgraph RT["Real-Time Warehouse (Flink 1.19.1 · 18 Jobs)"]
        DIM["DIM Split\nHBase 2.4.11"]
        DWD["DWD Layer\n9 Jobs / Kafka EOS"]
        DWS["DWS Layer\n7 Window Jobs (10s)"]
        DORIS["Apache Doris 2.1.7\n1 FE + 3 BE / 2PC"]
        PUB["Realtime Publisher\nSpring Boot + ECharts"]
        KAFKA --> DIM
        KAFKA --> DWD --> KAFKA
        KAFKA --> DWS --> DORIS --> PUB
        DIM -. Async Lookup / Redis Cache .-> DWS
    end

    subgraph OFF["Offline Warehouse (Dual Engine)"]
        ZETA["SeaTunnel 2.3.11 Zeta\nKafka -> HDFS Archive"]
        HDFS["HDFS 3.3.6\n1 NN + 2 DN"]
        SQL["Hive 3.1.3 / Spark SQL 3.5.3\n51 SQL (ODS->ADS + DQ)"]
        MYSQL_R["MySQL Report (16 Tables)\n+ Superset 4.1.1"]
        KAFKA --> ZETA --> HDFS --> SQL --> MYSQL_R
    end

    subgraph OBS["Reconciliation & Observability"]
        REC["3-Way Zero-Tolerance Reconciler\nGenerator / MySQL ADS / Doris DWS"]
        MON["Prometheus 2.54 + Grafana 11.2\ncAdvisor / Node / Kafka / Redis Exporters"]
        DORIS -. Verify .-> REC
        MYSQL_R -. Verify .-> REC
        GEN -. Truth .-> REC
    end
```

---

## 仓库结构

```text
.
├── README.md                          # 项目总览与快速开始
├── docs/
│   ├── architecture.md                # 批流分层设计、18 个实时作业清单、幂等与并行度说明
│   ├── benchmarks.md                  # 2万/10万/100万单压测、Hive vs Spark 对比、Chaos 故障与瓶颈分析
│   └── troubleshooting.md             # 乱序水位线、跨事务快照、共享盘 I/O 与容器联调排障指南
├── realtime-warehouse/                # 实时数仓源码（Maven 23 模块：Flink 1.19.1 + Publisher）
├── gmall-offline-data-warehouse/      # 离线数仓源码（51 份 SQL、双引擎脚本、9 项质检与基准测试）
└── warehouse-docker-env/              # 31 容器 Docker Compose、6 套 Dockerfile、35 份 SeaTunnel 配置与测试工具
```

---

## 快速开始

### 1. 环境要求

- **操作系统**：Ubuntu 22.04 LTS（x86_64，CPU 须支持 **AVX2** 以运行 Apache Doris 2.1.7 BE）
- **运行依赖**：Docker Engine + Docker Compose v2、Python 3.10+（项目编译在 `maven-builder` 容器内完成，宿主机无需安装 JDK / Maven）
- **推荐配置**：
  - 全栈一键启动：16 vCPU / 64 GiB RAM（或 8 vCPU / 64 GiB RAM）、≥ 120 GiB ESSD
  - 分阶段启停模式：8 vCPU / 32 GiB RAM（先跑离线计算，停掉离线计算容器后再启实时链路）

### 2. 初始化与启动集群

```bash
cd warehouse-docker-env

# 1. 安装/检查 Docker、调整 vm.max_map_count/ulimit、渲染配置与 Python 依赖
bash scripts/cloud_bootstrap.sh

# 2. 构建定制镜像并编译打包实时数仓（Maven 23 模块含单测）
docker compose --profile offline --profile realtime --profile viz --profile monitor build
docker compose --profile build run --rm maven-builder mvn clean package -DskipTests=false

# 3. 拉起全栈 31 容器并初始化 Kafka Topic / HDFS / HBase / Doris / Superset
docker compose --profile offline --profile realtime --profile viz --profile monitor up -d
bash scripts/init_cluster.sh --mode all

# 4. 反序提交全部 18 个 Flink 实时作业（先启 17 个下游，再启 OdsCdcToKafka）
# 单机 31 容器混部默认 --parallelism 1；多机集群或单独压测热点链路可按需传 --parallelism 4
bash scripts/build_and_start_realtime.sh --selector all --skip-build --parallelism 1 --startup-mode latest
```

> 也可以直接执行端到端自动化流程脚本（涵盖 `preflight → build → init → smoke → benchmark → chaos → export`，支持 `--from-step` 断点续跑）：
> ```bash
> bash scripts/run_cloud_acceptance.sh --date "$(date +%F)" --budget-minutes 360
> ```

### 3. 服务面板与 SSH 端口转发

建议仅对公网开放 `22 (SSH)`，通过本地端口转发访问各 Web UI：

```bash
ssh -N \
  -L 8070:127.0.0.1:8070 -L 8081:127.0.0.1:8081 -L 8030:127.0.0.1:8030 \
  -L 9870:127.0.0.1:9870 -L 8080:127.0.0.1:8080 -L 8089:127.0.0.1:8089 \
  -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 <your-ssh-host>
```

| 服务 | 容器节点 | 端口 | 用途 |
| :--- | :--- | :---: | :--- |
| Realtime Dashboard / API | `realtime-publisher` | `8070` | 实时数据大屏与 7 张 DWS 查询接口 |
| Flink Web UI | `flink-jobmanager` | `8081` | 18 个实时作业拓扑、反压与 Checkpoint 监控 |
| Apache Doris FE | `doris-fe` | `8030` / `9030` | Doris Web UI / MySQL 协议查询入口 |
| Apache Superset | `superset` | `8089` | 连接 MySQL `gmall_report` 的离线 BI 看板 |
| Grafana / Prometheus | `grafana` / `prometheus` | `3000` / `9090` | 主机、容器、Kafka、Redis、Flink、Doris 全栈监控 |
| HDFS / Spark / HBase | `namenode` / `spark-master` / `hbase` | `9870` / `8080` / `16010` | 存储块分布、Spark SQL 任务与 HBase 维表状态 |

---

## 基准测试摘要

在单台 **16 vCPU (AMD EPYC Zen 5, AVX2) / 61 GiB RAM / 128 GiB ESSD** 云主机（31 容器同机混部、18 个 Flink 作业并行度为 `1`）上，基于固定种子合成负载完成 3 档渐进压测与故障注入测试：

| 测试项 | 规模 / 范围 | 实测结果 |
| :--- | :--- | :--- |
| **在线首遍聚合（无回放）** | `1,000,000` 订单 / `1,300,029` 明细 / `4,000,000` PV / `¥11,449,183,954.90` GMV | 首次关键聚合核对 `2,156.25s`；7 路 DWS 新增迟到丢弃 `0`；18 作业失败 Checkpoint `0`；7 表均有 `VISIBLE` 2PC 事务 |
| **批流三方零容差对账** | 生成器真值 vs MySQL ADS vs Doris DWS | 34 省订单与 GMV、7 渠道 UV/SV/PV、首页/详情 UV 容差 `0`；`294,598` 组 SKU 10 秒窗口与源表逐组一致 |
| **离线双引擎 51 SQL 对比** | 100 万档同源 ODS（DIM 7 / DWD 10 / DWS 13 / ADS 16 / DQ 5） | Hive 3.1.3 `954s` vs Spark SQL 3.5.3 **`698s`（-26.8%，1.37x）**；四层订单/GMV 一致，9 项质检异常 `0` |
| **SeaTunnel 归档位点审计** | `topic_log` (5,083,103) + `topic_db` (9,732,262) | 合计 `14,815,365` 条 `read_committed` 消息复算，未解释差额 **`0`** |
| **TaskManager 故障注入** | 独立 100 单（20 QPS）期间强杀 `flink-taskmanager2`（8 槽） | **41 秒**自动恢复全部 18 个原作业 ID 并推进新 Checkpoint，业务净增 `+100 单 / +¥1,236,631.05` 零丢零重 |

> **测试范围说明**：上述压测使用单机容器化环境与固定种子合成业务日数据（加速压测模式显式放宽乱序容限至 `24h`，日常默认配置仍为 `5s`），用于验证批流一致性与单机资源瓶颈，不等同于生产多机集群持续吞吐或跨主机高可用 SLA。详细数据、采样曲线与瓶颈分析见 [docs/benchmarks.md](docs/benchmarks.md)。

---

## 文档导航

- **[系统架构与分层设计](docs/architecture.md)**：ODS → DIM → DWD → DWS → ADS 模型、18 个 Flink 作业清单、EOS/2PC 与幂等设计、并行度调优策略
- **[基准测试与性能分析](docs/benchmarks.md)**：2 万 / 10 万 / 100 万三档指标、Hive vs Spark 逐层耗时、SeaTunnel 位点审计、Chaos 故障演练与单盘 I/O 瓶颈剖析
- **[工程排障手册](docs/troubleshooting.md)**：跨分区乱序丢弃与 2PC 边界、跨事务快照一致性、共享云盘 I/O 争用及 31 容器联调常见坑位与解法
- **子模块文档**：[realtime-warehouse](realtime-warehouse/README.md) · [gmall-offline-data-warehouse](gmall-offline-data-warehouse/README.md) · [warehouse-docker-env](warehouse-docker-env/README.md) · [验收契约](warehouse-docker-env/docs/ACCEPTANCE_CONTRACT.md)
