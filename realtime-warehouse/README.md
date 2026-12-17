# GMall 实时数仓

这是一个基于 Flink 的电商实时数仓项目。输入是 Kafka 中的业务变更消息和用户行为日志，处理结果经过 DIM、DWD、DWS 三个阶段后写入 Apache Doris，查询服务再通过 HTTP 接口提供给可视化大屏。

仓库包含实时处理代码、Doris 建表 SQL 和一个 Spring Boot 查询服务，不包含 MySQL 业务系统、CDC 采集服务、Kafka 集群、HBase、Redis、Doris 或 Flink 集群的安装配置。

## 数据链路

```mermaid
flowchart LR
  log["Kafka topic_log"] --> log_split["DWD 日志分流"]
  log_split --> dwd_log["dwd_traffic_*"]
  db["Kafka topic_db"] --> db_split["DWD 业务分流"]
  db_split --> dwd_db["dwd_trade_* / dwd_interaction_*"]
  db --> dim["DIM 作业"]
  config["MySQL gmall_config"] --> dim
  dim --> hbase["HBase 维度表"]
  dwd_log --> dws["DWS 10 秒窗口"]
  dwd_db --> dws
  hbase --> dws
  dws --> doris["Apache Doris"]
  doris --> api["realtime-publisher"]
  api --> sugar["百度 Sugar"]
```

处理边界如下：

- `topic_log` 由 `DwdBaseLog` 拆成启动、错误、页面、动作和曝光 5 个主题；
- `topic_db` 由 `DwdBaseDb` 根据 `gmall_config.table_process_dwd` 分流，具体事实作业再做关联和清洗；
- `DimApp` 读取 `gmall_config.table_process_dim`，把维度数据写入 HBase，并在维度更新时删除 Redis 缓存；
- 7 个 DWS 作业从 DWD 主题读取数据，按 10 秒窗口聚合后写入 Doris；
- `realtime-publisher` 只查询 Doris，不参与 Flink 计算。

## 模块结构

```text
realtime-warehouse/
├── realtime-common/       公共配置、Flink 基类、Kafka/HBase/Redis/Doris 工具类
├── realtime-dim/           维度配置广播、HBase 建表和维度写入
├── realtime-dwd/           9 个 DWD 作业：日志分流、业务分流和事实加工
├── realtime-dws/           7 个 DWS 窗口作业
├── realtime-publisher/     Spring Boot + MyBatis 查询接口
├── sql/doris/schema.sql    7 张 Doris DWS 表的建表脚本
├── docs/                   架构、配置、作业和运行说明
└── pom.xml                Maven 聚合工程
```

根目录、`realtime-dwd` 和 `realtime-dws` 下的 `Main.java` 是 IDE 生成的示例类，不是实时任务入口。实际入口是各作业模块 `app` 包中的类，清单见[作业说明](docs/jobs.md)。

## 快速开始

请先阅读[运行指南](docs/operations.md)。下面只列出主流程：

```bash
# 1. 创建 Doris 数据库和 7 张 DWS 表
mysql -h <doris-host> -P 9030 -u <user> -p < sql/doris/schema.sql

# 2. 构建工程（需要 JDK 8、Maven 和可访问的 Maven 仓库）
mvn clean package -DskipTests

# 3. 启动查询服务，默认监听 8070
mvn -pl realtime-publisher spring-boot:run
```

Flink 作业需要分别提交到 Flink 集群或在 IDE 中运行。提交前要配置 Kafka、MySQL、HBase、Redis、Doris 和 Checkpoint；Flink 作业入口和启动参数见[作业说明](docs/jobs.md)。

## 查询接口

查询服务默认端口为 `8070`，接口返回面向图表的 JSON：

| 接口 | 参数 | 返回内容 |
| --- | --- | --- |
| `GET /gmv` | `date=yyyyMMdd`，可省略 | 指定日期 GMV |
| `GET /province` | `date=yyyyMMdd`，可省略 | 各省份交易金额地图数据 |
| `GET /ch` | `date=yyyyMMdd`、`limit`，均可省略 | 渠道 UV 排名 |

未传 `date` 时使用查询服务所在机器的当前日期；`/ch` 的 `limit` 默认值为 10。接口字段和查询 SQL 见[发布服务说明](docs/publisher.md)。

## 配置原则

- Flink 作业优先读取 JVM 系统属性，其次读取 `REALTIME_*` 环境变量，最后使用代码中的默认值；
- 查询服务读取 `DORIS_JDBC_URL`、`DORIS_JDBC_USERNAME` 和 `DORIS_JDBC_PASSWORD`；
- Kafka 消费默认从最新位点开始，使用 `-Dkafka.startup.mode=timestamp -Dkafka.startup.timestamp=<毫秒时间戳>` 才会按时间点启动；
- `BaseApp` 和 `BaseSQLApp` 默认每 60 秒做一次 Exactly-Once checkpoint，但 Doris Sink 当前关闭两阶段提交，不应把整条链路描述成端到端 Exactly-Once；
- 真实地址、账号、密码和内网穿透配置不应提交到 Git。

详细变量和部署依赖见[配置说明](docs/configuration.md)。

## 文档导航

- [架构说明](docs/architecture.md)：分层职责、主题流向和存储关系。
- [作业说明](docs/jobs.md)：DWD/DWS 入口类、消费主题、窗口和输出表。
- [配置说明](docs/configuration.md)：运行时配置、启动位点和组件要求。
- [运行指南](docs/operations.md)：建表、构建、提交、查询和排障。
- [发布服务说明](docs/publisher.md)：API 参数、响应结构和 Doris 查询。

## 许可证

当前仓库未包含 `LICENSE` 文件。对外发布或用于生产前，请按实际授权情况补充许可证和第三方依赖声明。
