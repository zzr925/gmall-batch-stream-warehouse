# Warehouse Route 1 Multi-Node Docker Environment

面向阿里云按量付费 ECS 的多节点 Docker 数仓运行与压测环境（路线一：标准稳定多节点方案）。

## 1. 阿里云 ECS 选型建议

| 配置项 | 全开推荐（一次全启） | 经济分档（分阶段启停） | 说明 |
| :--- | :--- | :--- | :--- |
| 实例规格 | **8C64G**（如 `ecs.r7.2xlarge` / `ecs.r6e.2xlarge`） | **8C32G**（如 `ecs.g7.2xlarge` / `ecs.c7.2xlarge`） | Doris 2.1 BE 要求 **x86_64 + AVX2**，勿选 ARM 或无 AVX2 突发实例 |
| 操作系统 | Ubuntu 22.04 LTS（64位） | Ubuntu 22.04 LTS（64位） | 原生支持 Docker Engine + Compose v2 |
| 系统盘 | 100 GB ESSD PL0/PL1 | 100 GB ESSD PL0/PL1 | Docker 镜像 + Maven 缓存 + HDFS/Doris 数据 |
| 公网带宽 | 按使用流量（50~100 Mbps） | 按使用流量（50~100 Mbps） | SSH 隧道查看 Web UI，不跑大流量下载几乎不花钱 |
| 登录方式 | 绑定 SSH 密钥对（`.pem`） | 绑定 SSH 密钥对（`.pem`） | 在本地 `~/.ssh/config` 配别名 `aliyun-ecs`，全程免密安全连接 |

> 建议安全组仅放行 **22 (SSH)** 端口；Flink/Doris/Grafana/Superset/Publisher 等 Web UI 统一通过 SSH 本地端口转发访问，避免暴露管理端口到公网。

## 2. 上传与初始化

### 2.1 本地打包（Windows 已就绪）

```powershell
pwsh -File .\warehouse-docker-env\scripts\package_for_cloud.ps1
```

### 2.2 上传到阿里云 ECS 并初始化环境

```bash
scp .\warehouse-docker-env\dist\warehouse-route1-bundle.tar.gz aliyun-ecs:/opt/
ssh aliyun-ecs "mkdir -p /opt/warehouse && tar -xzf /opt/warehouse-route1-bundle.tar.gz -C /opt/warehouse && bash /opt/warehouse/warehouse-docker-env/scripts/cloud_bootstrap.sh"
```

## 3. 启动方案

进入云端工作目录：`cd /opt/warehouse/warehouse-docker-env`

> `JOB_PARALLELISM=1`，18 个实时作业合计占用 18 个 slot。Compose 默认每个 TM 20 个 slot；2026-12-17 实测为单机 16 vCPU、61 GiB、两个 TM 各 10 个 slot，故障后需等 TM2 重启。首次建表使用非破坏性 `init_cluster.sh`，不要在恢复时使用 `--reset-doris`。详见 [ACCEPTANCE_CONTRACT.md](docs/ACCEPTANCE_CONTRACT.md)。

### 3.0 推荐：一键集中验收入口（8C64G）

```bash
mkdir -p logs
set -o pipefail
bash scripts/run_cloud_acceptance.sh --date "$(date +%F)" --budget-minutes 360 2>&1 | tee "logs/cloud-$(date +%Y%m%d%H%M%S).log"
```

失败会自动打包 `logs/acceptance_<run_id>.tar.gz`。保留每一次运行的证据和完整日志，后续成功包可能把已完成阶段标成 `SKIPPED`。完整验收禁止跳过 smoke 或 benchmark。预算只告警，续跑会重新计时，另按实际开机时间控制费用。

#### 同日失败后续跑

1. 固定首次运行的 `T`。按 `T-4`、`T-2`、`T` 顺序执行，先确认 smoke 三方零容差、七表非空及 2PC 提交，才可进入 benchmark。不要在已处理后续日期的环境倒序重跑首日。
2. 有 `.loading`、真值丢失或批次不全时先查 MySQL、Kafka、原始日志和已导出包。改 `--run-id` 不隔离数据。禁止删除防重标记后重造数据，也不能用观测结果反填真值。
3. 原批完整时 `--reuse-load` 仅复用起始步骤的真值与输入；ODS 也完整时再加 `--reuse-ods`，执行前复核归档清单、订单、明细、金额、页面数。此例只适用于 smoke 已通过、benchmark 已注入且 ODS 完整的情况：

```bash
T=2026-12-17  # 示例；使用原始验收日期
set -o pipefail
bash scripts/run_cloud_acceptance.sh --from-step benchmark --date "$T" --budget-minutes 360 \
  --reuse-load --reuse-ods 2>&1 | tee "logs/cloud-$(date +%Y%m%d%H%M%S).log"
```

4. 若四分区历史加速注入触发 `numLateRecordsDropped`，须先保留首遍指标。确认目标日已关闭、没有并发写入、Kafka 从造数开始至当前仅含这批及其推进事件。`--start-ms` 是 Kafka **写入时间**，不是业务日；新批次默认读同名 `*_start_ms.log`。先独立回放验证，再决定是否发布：

```bash
manifest="logs/benchmark_expected_$(date -d "$T - 2 days" +%F).json"
python3 tools/replay_dws.py "$manifest" 2>&1 | tee "logs/cloud-replay-$(date +%Y%m%d%H%M%S).log"
```

显式 `--publish` 会重新执行隔离回放，核验后备份原分区、逐表替换并复核；七表之间不原子。总控不会自动发布。发布后仍须完成离线与实时三方零容差对账。Chaos 默认阻止同日二次注入，若故障后中断，保留基线和真值排查，禁止盲目再跑。

### 3.1 8C64G 全开模式

```bash
docker compose --profile offline --profile realtime --profile viz --profile monitor up -d --build
bash scripts/init_cluster.sh --mode all
bash scripts/build_and_start_realtime.sh --selector all --parallelism 1
```

### 3.2 8C32G 分阶段模式（先离线、后实时）

1. **阶段 A：共享基础 + 离线引擎 + CDC 采集 + 监控**
   ```bash
   docker compose --profile offline --profile monitor up -d --build
   bash scripts/init_cluster.sh --mode offline
   ```
2. 完成离线全链路、Hive (`local` MR) vs Spark (`Standalone`) 基准压测后，仅停掉离线计算容器释放内存（保留 MySQL / Kafka / HDFS / Vector / Flink-CDC）：
   ```bash
   bash scripts/stop_offline_compute.sh
   ```
3. **阶段 B：实时链路 + 可视化**
   ```bash
   docker compose --profile realtime --profile viz up -d --build
   bash scripts/init_cluster.sh --mode realtime
   bash scripts/init_cluster.sh --mode viz
   bash scripts/build_and_start_realtime.sh --selector all --parallelism 1
   ```

## 4. 端口与服务面板

通过 SSH 隧道转发常用 Web 端口：

```bash
ssh -N -L 8081:127.0.0.1:8081 -L 8070:127.0.0.1:8070 -L 8030:127.0.0.1:8030 \
  -L 9870:127.0.0.1:9870 -L 8080:127.0.0.1:8080 -L 3000:127.0.0.1:3000 \
  -L 9090:127.0.0.1:9090 -L 8089:127.0.0.1:8089 aliyun-ecs
```

| 服务 | 容器节点 | 端口 | 用途 |
| :--- | :--- | :--- | :--- |
| RealTime Dashboard / API | `realtime-publisher` | `8070` | 实时数据大屏 (`index.html`) 与 7 张 DWS 接口 |
| Flink Web UI | `flink-jobmanager` | `8081` | 18 个实时作业状态与 Checkpoint 监控 |
| Apache Doris FE | `doris-fe` | `8030` / `9030` | Doris Web UI / MySQL 协议查询入口 |
| Apache Superset | `superset` | `8089` | 连接 MySQL `gmall_report` 的离线 BI 看板 |
| Grafana | `grafana` | `3000` | Prometheus 系统与数仓全链路监控面板 (`admin/admin123`) |
| Prometheus | `prometheus` | `9090` | 时序指标采集与查询 |
| HDFS NameNode | `namenode` | `9870` | HDFS 存储与块分布概览 |
| Spark Master | `spark-master` | `8080` | Spark 3.5 on Hive 任务监控 |
| HBase Master | `hbase` | `16010` | `realtime_warehouse` 维表检查 |

## 5. 全链路验证与压测命令

### 5.1 独立调试造数（与集中验收共用数据源，不能叠加运行）

```bash
T=$(date +%F)
TARGET_DATE=$(date -d "$T - 4 days" +%F)
python3 tools/load_generator.py --mode custom --start-date "$TARGET_DATE" --days 1 \
  --orders-per-day 300 --logs-per-day 1500 --time-mode ordered --emit-watermark-flush \
  --seed 42 --expected-output "logs/smoke_expected_${TARGET_DATE}.json"
```

> 独立命令没有总控的防重、加购窗口推进和检查点检查，正式 Gate 3 请使用 3.0 的总控入口。

### 5.2 离线归档 + 首日加载 + 日常调度

```bash
OFFLINE_DIR=/opt/warehouse/gmall-offline-data-warehouse
bash scripts/run_kafka_archive.sh "${TARGET_DATE}"
INITIAL_CDC_MODE=live bash "${OFFLINE_DIR}/bin/run_initial_load.sh" "${TARGET_DATE}"
```

### 5.3 Hive vs Spark 引擎同源压测对比

```bash
bash "${OFFLINE_DIR}/bin/run_e2e_benchmark.sh" benchmark-engines "${TARGET_DATE}"
bash "${OFFLINE_DIR}/bin/run_e2e_benchmark.sh" idempotency-check "${TARGET_DATE}"
```

### 5.4 流批对账（Doris DWS vs MySQL ADS）

```bash
python3 tools/reconcile_batch_stream.py --date "${TARGET_DATE}" --expected "logs/smoke_expected_${TARGET_DATE}.json" \
  --tolerance 0 --check-all-dws --output "logs/smoke_reconcile_${TARGET_DATE}.md"
```

### 5.5 2PC + Checkpoint 故障注入测试

```bash
bash scripts/run_chaos_test.sh "$(date +%F)"
```

仅在业务静默、双交易窗口和检查点已就绪时运行。脚本按每秒一批 20 单注入，在注入期间强杀 TM2；两个 10 秒窗口均已消费、无新增迟到丢弃、两个消费组的四个分区均追到末尾后，才发送次日推进订单。upsert 重投会产生撤回，窗口输入条数可大于唯一明细数，仍以独立真值和 Doris 净增验收。对账超时不可手填成功报告。

同日复测须先归档失败包、确认原批的订单与明细已完整落地，并核对分省和 SKU 基线。如果水位已推进至次日，旧窗口无法继续接受当天事件。仅在隔离实验环境停写、确认消费已追平且对账通过后，才可保存旧交易作业的 savepoint，以新标签从最新位点启动两个新窗口，等检查点完成再开启**独立新批次**。这不是从旧状态恢复，也不是正常生产重启流程。

### 5.6 本次实测证据复核（本地 PowerShell，Python 3.11）

`verify_acceptance.py` 针对默认规模及本次留存的 Gate 2、2PC、完整总控日志，按各次运行的阶段顺序复核。自定义规模或缺失专项取证日志不能直接用它认定通过。下载和解压均应在私有目录，早期包可能含环境变量快照。复核时使用新的解压目录。

```powershell
Set-Location <your-private-evidence-dir>
scp 'aliyun-ecs:/opt/warehouse/warehouse-docker-env/logs/acceptance_*.tar.gz' .
ssh aliyun-ecs 'cd /opt/warehouse/warehouse-docker-env/logs && sha256sum acceptance_*.tar.gz' | Set-Content -Encoding utf8 acceptance.sha256
python -B warehouse-docker-env/tools/verify_acceptance.py acceptance.sha256 acceptance_evidence
```

校验完成立即在云控制台释放实例，另核对保留磁盘等计费资源。不要将原始证据提交 Git 或放入部署包。

### 5.7 追加压测（隔离测试环境）

在 Windows 上使用 `pwsh -File .\scripts\package_for_cloud.ps1 -Scale` 生成独立的 `dist/warehouse-route1-scale-bundle.tar.gz`，保留上一版部署包。不要对已运行的 ECS 直接执行冷启动命令。

仅适用于常规 Gate 3 已通过、停止其他注入的单机测试环境。详见[压测口径](docs/ACCEPTANCE_CONTRACT.md#6-accelerated-scale-runs)。模拟日必须晚于现有数据，且相邻两批至少间隔 3 天。原实测的日期已使用，**不得在同一套环境重跑**。检查七表动态分区覆盖到最后业务日 +2；在原实测环境把七表 `dynamic_partition.end` 从 3 扩至 10，未清表。不要把模拟未来数据的库直接用于今天的实时演示。

安装新版本后，冷启动用 `DWS_OUT_OF_ORDER_SECONDS=86400` 显式传给 `build_and_start_realtime.sh`。在有状态集群上，先核实无在途数据及外部写入，保留旧 JAR 和保存点；**不可直接覆盖运行中的 Flink 容器**。以下为已部署新 JAR、18 作业静默后的调整步骤。`scale_heap` 为原实测批次名，新现场用全新的 `scale_` 前缀名称并同步调整取证路径：

```bash
set -e
set -a
source .env
set +a
export FLINK_TM_SLOTS=10 FLINK_TM_MEM=19456m FLINK_JM_MEM=2048m FLINK_TM_MANAGED_FRACTION=0.15
python3 tools/scale_cluster.py stop scale_heap
docker compose --profile realtime up -d --no-deps --force-recreate flink-jobmanager flink-taskmanager1 flink-taskmanager2
# 等 REST 就绪、两个 TM 注册，再从本次保存点恢复。
python3 tools/scale_cluster.py restore scale_heap --seconds 86400
```

在同一 shell 设置三个全新日期 `D1`、`D2`、`D3`。先核实每档 `online.json`、`2pc.tsv`、资源余量再升档。`run_scale_million.sh` 通过在线检查后会运行离线链路，向测试库发布 ADS，建议从 ECS 本机的独立作业执行。`tools/scale_host.py <systemd单元名> <块设备名> logs/scale/$D3/host.jsonl` 为 15 秒主机采样器，在 `D3` 目录创建后启动，取证时保留采样起止时间。

```bash
set -o pipefail
python3 -u tools/scale_benchmark.py --date "$D1" --orders 20000 2>&1 | tee -a logs/scale/regression.log
python3 tools/scale_report.py "logs/scale/$D1" --collect
python3 -u tools/scale_benchmark.py --date "$D2" --orders 100000 2>&1 | tee -a logs/scale/preload.log
python3 tools/scale_report.py "logs/scale/$D2" --collect
bash scripts/run_scale_million.sh "$D3" "$D2"
python3 tools/scale_status.py "logs/scale/$D3"
python3 tools/scale_audit.py "logs/scale/$D1" "logs/scale/$D2" "logs/scale/$D3"
python3 tools/scale_audit.py --offline-channels "logs/scale/$D3"
python3 tools/scale_archive_audit.py "logs/scale/$D3"
```

中断后先看 `logs/scale/<日期>/` 和 `million-<日期>.log`。只有生成完成且作业 ID 未变时，才可给 `scale_benchmark.py` 加 `--resume` 继续验证。仅有 `closing.json` 而没有 `closed.json` 时必须人工核对推进事件，不得补造整批。`--collect` 仅首次采集交易凭据时使用。原批次通过在线门禁后，`bash scripts/run_scale_offline.sh "$D3"` 按成功标记续跑。新批次使用新目录，不能复制其他批次的成功标记。

`--offline-channels` 在原对账完成后从离线会话表复算分渠道 UV、SV、PV。归档审计可以在 `archive.done` 后独立运行一次，需 Kafka 最早位点仍为 0；数据库主题末端有事务控制记录间隙，控制台消费者可能在已读到边界消息后等待超时。以四分区末条可见位点、边界事件和两主题逐项计数均通过且生成 `archive_audit.json` 为准。不要再次提交归档或覆盖审计文件。

本次现场的 `scale_evidence.py pack` 采用**固定证据清单**，包含 `regression.log`、`preload.log`、`scale_heap/restored.json`、`io-trial.log` 和百万档主机采样。完整包另含 `scale_idle`：在线取证且归档完成后，仅支付成功与订单取消两个 DWD 作业在静默期由保存点恢复至 120 秒检查点间隔。`python3 tools/scale_cluster.py verify-idle scale_idle --idle-after "$D3"` 仅核对这次调整并保存新快照。该调整和磁盘限速均不是例行压测步骤，其他现场按实际操作独立留证，不得复制原实测记录。回传后用 `python -B tools/scale_evidence.py verify <包> <SHA256> <新目录>` 校验、解压及复算；完整验证需保留对应的离线 SQL 源码。证据仅私下留存。
