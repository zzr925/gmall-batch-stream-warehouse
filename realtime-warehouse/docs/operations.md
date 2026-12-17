# 运行指南

本文说明如何准备依赖、建表、构建和启动项目。它不是一键部署手册；项目本身不包含 Kafka、MySQL CDC、HBase、Redis、Doris 或 Flink 集群安装文件。

## 1. 环境要求

代码按以下版本编译：

- JDK 8；
- Maven；
- Flink 1.17.1；
- Hadoop 客户端 3.3.4（仅在 checkpoint 使用 HDFS 等场景需要）；
- Flink CDC 2.4.2；
- HBase 2.4.11；
- Doris Flink Connector 1.5.2；
- Spring Boot 2.7.12（查询服务）。

实际运行还需要 Kafka、MySQL、HBase、Redis、Doris 和 Flink 集群，以及 `gmall_config` 库中的两张配置表。版本必须与部署集群兼容。

## 2. 建立 Doris 表

`sql/doris/schema.sql` 会创建 `realtime_warehouse` 数据库和 7 张 DWS 表。脚本包含删除表语句，只能在确认数据可重建时执行：

```bash
mysql -h <doris-host> -P 9030 -u <user> -p < sql/doris/schema.sql
```

建表后检查动态分区是否创建成功，尤其是 `cur_date` 分区、FE 地址和副本数。

## 3. 构建 Maven 工程

```bash
mvn clean package -DskipTests
```

根工程是 Maven 聚合工程，会构建 `realtime-common`、DIM、DWD、DWS 和 `realtime-publisher`。DWD 目录下的三个 `Test*.java` 是 Flink API 学习测试，不是生产作业；当前仓库没有完整的自动化集成测试环境。

如果构建失败，优先检查 JDK 版本、Maven 仓库是否能下载 Flink Connector 依赖，以及子模块之间的 `provided` 依赖是否由 Flink 集群提供。

## 4. 启动查询服务

先配置 Doris JDBC 连接，再启动 Spring Boot：

```bash
export DORIS_JDBC_URL='jdbc:mysql://doris-fe:9030/realtime_warehouse'
export DORIS_JDBC_USERNAME='warehouse_reader'
export DORIS_JDBC_PASSWORD='use-a-secret-store'

mvn -pl realtime-publisher spring-boot:run
```

验证服务是否启动：

```bash
curl 'http://localhost:8070/gmv?date=20240101'
curl 'http://localhost:8070/province?date=20240101'
curl 'http://localhost:8070/ch?date=20240101&limit=10'
```

查询结果为空通常表示 Doris 对应日期分区还没有 DWS 输出，不一定是 API 错误。

## 5. 启动 Flink 作业

运行前先准备：

1. Kafka 中存在 `topic_log`、`topic_db`，并能访问上游消息；
2. MySQL 中存在 `gmall_config.table_process_dim` 和 `gmall_config.table_process_dwd` 配置；
3. HBase 命名空间、Redis 数据库和 Doris 目标表可访问；
4. Checkpoint 路径对 Flink 运行账号可写；
5. 所有作业使用同一套环境变量，但每个作业使用独立 Kafka group ID。

各作业入口、主题、端口和输出表见[作业说明](jobs.md)。本地 IDE 调试时直接运行对应类的 `main` 方法；集群运行时使用 Maven 打出的 jar，并显式传入系统属性：

```bash
flink run \
  -Drealtime.kafka.brokers=kafka-1:9092,kafka-2:9092 \
  -Drealtime.doris.fe-nodes=doris-fe:8030 \
  -Drealtime.doris.database=realtime_warehouse \
  -Drealtime.checkpoint.storage=hdfs:///flink/checkpoints \
  -Dkafka.startup.mode=latest \
  <job-jar>
```

实际提交命令会根据部署平台和打包产物调整；多个作业不能通过一个 `main` 类一次性启动，必须分别提交。

## 6. 推荐启动顺序

```text
1. Kafka、MySQL、HBase、Redis、Doris、Flink 基础服务
2. gmall_config 配置表和维度初始数据
3. Doris 建表
4. DimApp
5. DwdBaseLog、DwdBaseDb
6. 业务 DWD 作业
7. DWS 作业
8. realtime-publisher
```

维度作业先启动可以减少 DWS 异步查询不到维度的情况。DWD 作业启动顺序没有严格依赖，但支付、取消等关联作业需要上游 DWD 主题持续产出。

## 7. 排障顺序

1. 先看 Flink JobManager/TaskManager 日志和作业是否处于 `RUNNING`。
2. 检查 Kafka topic、group、起始位点和消费 lag。
3. 检查 MySQL CDC 用户权限，以及 `gmall_config` 配置是否匹配实际表名和变更类型。
4. 检查 HBase 表、列族、行键和 Redis 连接。
5. 检查 Doris 表、动态分区和 Stream Load 错误。
6. 最后访问 API，区分“没有数据”和“查询服务连接失败”。

Flink 作业的 checkpoint 保留并不等于 Doris 已经端到端 Exactly-Once。当前 Doris Sink 关闭了两阶段提交，重启或重试时应核对聚合模型和业务结果。
