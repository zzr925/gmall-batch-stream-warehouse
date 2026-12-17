# 工程排障手册（Troubleshooting & Lessons Learned）

本文汇总在本项目 31 容器云端联调与百万级压测过程中实际定位并解决的典型工程问题，涵盖流式乱序语义、分布式快照一致性、单机 I/O 争用及多组件容器化集成陷阱。

---

## 1. 流式计算与一致性排障

### 1.1 开了 Doris 2PC，为何加速压测首遍仍大量丢数？

- **现象**：早期 2 万单 / 8 万 PV 压测在 `8.38s` 内注入完毕，首遍 Doris 省份窗口仅产出 `8,198` 单（迟到丢弃 `15,993`），流量窗口仅产出 `14,558` PV（迟到丢弃 `65,442`）。
- **根因**：
  1. Kafka 4 个分区的消费进度存在微小偏差；当一整天（24 小时事件时间跨度）的合成数据被压缩到数秒内写入时，不同分区合流后的事件时间乱序远超日常默认的 `5s` `BoundedOutOfOrderness` 容限。
  2. 较快分区提前推高 Watermark 关闭了旧窗口，后续到达的历史记录直接被 Flink 窗口算子丢弃。
  3. **Doris 2PC 只保障“窗口已输出数据”的原子可见性，无法恢复上游窗口已丢弃的迟到事件。**
- **解法**：
  - 保留日常默认 `5s` 乱序容限不变；在加速业务日压测模式通过 `DWS_OUT_OF_ORDER_SECONDS=86400` 显式放宽乱序容限，并将订单明细双流关联状态 TTL 由 `10s` 延至 `120s`。
  - 在 `scale_benchmark.py` 关窗前引入**七路消费屏障**：校验 7 个窗口的 Kafka 输入增量、执行尝试、迟到丢弃数为 0、四分区提交位点追平及新 Checkpoint 完成，再发送 `D+2` 推进事件触发关窗（推进事件不计入目标日统计）。

### 1.2 跨事务快照读导致的校验误报（SKU 294,129 vs 294,598）

- **现象**：百万档三方对账通过后，严格行数复查显示 SKU 窗口表初查 `294,129` 行，复查 `294,598` 行（差 `469` 行），触发校验失败。
- **根因**：查询 Doris Stream Load 回执确认，SKU 数据分两笔 2PC 事务提交：事务 `315`（`294,129` 行，18:50:13 发布）与事务 `322`（`469` 行，18:50:22 发布）。原校验脚本将“查行数”与“查总金额”拆成两条独立 SQL，执行窗口恰好跨越了第二笔发布时刻。
- **解法**：
  - 通过 `tools/scale_sku_audit.py` 从 MySQL `order_detail.create_time` 按 `(10 秒窗口, SKU)` 重算全量 `294,598` 组，与 Doris 逐组核对 100% 吻合，排除数据错漏。
  - 改造 `tools/replay_dws.py` 将行数与金额合并在同一条快照查询中读取，并增加验前/验后七表行数稳定性检查；同时修复脚本 `EXIT` trap 先执行 `date` 导致掩盖非零退出码的 bug。

### 1.3 Chaos 演练中 Upsert 重投导致的窗口计数保护误触发

- **现象**：强杀 `flink-taskmanager2` 重启恢复期间，订单明细 DWD 出现重投与撤回消息（`204` 条消息含 `127` 个唯一明细、`77` 条重复投递，下游产生 `77` 条撤回，窗口总输入 `281` 条），原脚本严格断言 `窗口输入数 == 127` 导致提前中止。
- **解法**：将故障恢复屏障改为核验唯一明细覆盖、四分区消费 Lag 归零及业务静默后触发关窗，最终以独立真值对比 Doris 净增（`+100 单 / +1,236,631.05 元`）作为正确性判定。

---

## 2. 资源与性能排障

### 2.1 CPU 仅 15% 但写入速度从 57s 退化到 409s

- **现象**：百万档写入后期，每 10 万单耗时由 `56.95s` 退化至 `409.44s`，但整机 CPU 均值仅 `15.47%`。
- **根因**：主机 15 秒采样捕获到单块共享云盘写入飙升至 `132.73 MiB/s`、`I/O Wait = 32.89%`（同期 CPU 仅 `5.71%`），Flink Checkpoint（约 `1,307 MiB` 状态）刷写 HDFS 与 MySQL/Kafka 落盘发生严重磁盘 I/O 争用。
- **建议**：单机场景勿因 CPU 偏低而盲目提升并行度；生产环境应分离 MySQL 数据盘、Kafka 日志盘与 HDFS/Checkpoint 存储，并根据负载调优 Checkpoint 间隔。

---

## 3. 容器化多组件集成排障

| 组件 | 遇到的实际故障 | 根因与修复方案 |
| :--- | :--- | :--- |
| **Docker 网络 / Java URI** | Hive CLI 与 Spark SQL 连 Metastore 报 `URISyntaxException: Illegal character in hostname` | Docker Compose 默认网络名 `warehouse-docker-env_warehouse_net` 含下划线 `_`，Java 反查规范域名违反 RFC 规范 → 在 `docker-compose.yml` 显式指定 `networks.warehouse_net.name: warehouse-net` |
| **MySQL 8.0 Binlog** | `World-writable config file '/etc/mysql/conf.d/warehouse.cnf' is ignored`，导致 CDC 所需 Binlog 未生效 | 跨平台打包解压使 `.cnf` 权限变为 `0666/0777` 被 MySQL 静默忽略 → 在 `cloud_bootstrap.sh` 显式 `chmod 644 config/mysql/*.cnf` 并确认 `binlog_format=ROW`、`binlog_row_image=FULL` |
| **HDFS NameNode** | 容器启动循环报错 `java.io.IOException: NameNode is not formatted` | Docker 卷预创建空目录 `/hadoop/dfs/name`，导致镜像跳过自动初始化 → 启动命令改为检测 `/hadoop/dfs/name/current` 不存在时幂等执行 `hdfs namenode -format -force -nonInteractive` |
| **Hive Metastore / HS2** | Metastore 重启报 `Table 'ctlgs' already exists`；HS2 误用 Derby 建表语法打向 MySQL | Metastore 改为幂等入口（`schematool -dbType mysql -info \|\| -initSchema`）；HS2 显式配置 `IS_RESUME: "true"` 与 `DB_DRIVER: mysql` |
| **HBase 2.4.11** | `Master is initializing`，RegionServer 永不启动且 WAL 反复低副本滚动 | Master 监听 `hbase:16000` 而非 `127.0.0.1:16000`，探活脚本死等超时；且双 DataNode 下默认 3 副本触发 WAL 滚动 → 探活改为 `hbase 16000` 并在 `hbase-site.xml` 设置 `dfs.replication=2` |
| **Flink 1.19 镜像构建** | `cp /opt/flink/opt/flink-metrics-prometheus-*.jar` 报文件不存在 | Flink 1.19 官方镜像已将 Prometheus Reporter 移至 `/opt/flink/plugins/metrics-prometheus/` 自动加载 → Dockerfile 改为兼容检测 `opt/` 或 `plugins/` |
| **Vector 0.42** | 日志输出内置 Demo 假数据，未采集应用日志到 Kafka | 镜像默认读取内置 `/etc/vector/vector.yaml` 忽略 `vector.toml` → 在 `docker-compose.yml` 显式传入 `command: ["--config", "/etc/vector/vector.toml"]` |
| **Debian 11 旧源 404** | Hive / Spark 容器内 `apt-get` 拉取 `bullseye-security` 404 | 仅需下载 MySQL JDBC 驱动，无需容器内 `apt-get` → 改用 BuildKit 原生 `ADD` 直接拉取 `mysql-connector-j-8.0.31.jar` |
| **SeaTunnel 2.3.11 镜像** | Docker Hub 大层拉取易超时卡死 | 改为基于 `eclipse-temurin:8-jre` + Apache 官方 `2.3.11` 二进制包与插件安装脚本构建，构建耗时 < 2 分钟 |
| **Spark SQL / Hive 兼容** | ADS 覆写报读写同路径冲突；部分 SQL 组循环只执行首份 | 引入 `_stage_` 过渡表与 `dt <>` 覆写；循环内 `docker exec -i` 改为 `</dev/null` 隔离 stdin 避免吃掉循环输入流 |
