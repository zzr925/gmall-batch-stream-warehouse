# 配置说明

配置读取逻辑集中在 [`Constant.java`](../realtime-common/src/main/java/io/github/zzr20/realtimewarehouse/common/constant/Constant.java)。除查询服务外，Flink 作业的优先级都是：JVM 系统属性 > 环境变量 > 代码默认值。

## 1. Flink 作业配置

| 系统属性 | 环境变量 | 默认值 | 用途 |
| --- | --- | --- | --- |
| `realtime.kafka.brokers` | `REALTIME_KAFKA_BROKERS` | `localhost:9092` | Kafka Broker 列表 |
| `realtime.mysql.host` | `REALTIME_MYSQL_HOST` | `localhost` | MySQL 主机 |
| `realtime.mysql.port` | `REALTIME_MYSQL_PORT` | `3306` | MySQL 端口 |
| `realtime.mysql.username` | `REALTIME_MYSQL_USERNAME` | `root` | MySQL 用户 |
| `realtime.mysql.password` | `REALTIME_MYSQL_PASSWORD` | 空 | MySQL 密码 |
| `realtime.hbase.namespace` | `REALTIME_HBASE_NAMESPACE` | `realtime_warehouse` | HBase 命名空间 |
| `realtime.hbase.zookeeper.quorum` | `REALTIME_HBASE_ZOOKEEPER_QUORUM` | `localhost` | HBase ZooKeeper 地址 |
| `realtime.hbase.zookeeper.port` | `REALTIME_HBASE_ZOOKEEPER_PORT` | `2181` | HBase ZooKeeper 端口 |
| `realtime.redis.host` | `REALTIME_REDIS_HOST` | `localhost` | Redis 主机 |
| `realtime.redis.port` | `REALTIME_REDIS_PORT` | `6379` | Redis 端口 |
| `realtime.redis.database` | `REALTIME_REDIS_DATABASE` | `2` | Redis DB 编号 |
| `realtime.doris.fe-nodes` | `REALTIME_DORIS_FE_NODES` | `localhost:8030` | Doris FE HTTP 地址 |
| `realtime.doris.database` | `REALTIME_DORIS_DATABASE` | `realtime_warehouse` | Doris 数据库 |
| `realtime.doris.username` | `REALTIME_DORIS_USERNAME` | `root` | Doris 用户 |
| `realtime.doris.password` | `REALTIME_DORIS_PASSWORD` | 空 | Doris 密码 |
| `realtime.checkpoint.storage` | `REALTIME_CHECKPOINT_STORAGE` | `file:///tmp/realtime-warehouse/checkpoints` | Flink checkpoint 根路径 |
| `realtime.hadoop.user` | `HADOOP_USER_NAME` | 空 | Hadoop 用户名 |

示例：

```bash
export REALTIME_KAFKA_BROKERS='kafka-1:9092,kafka-2:9092'
export REALTIME_MYSQL_HOST='mysql-host'
export REALTIME_MYSQL_USERNAME='cdc_user'
export REALTIME_MYSQL_PASSWORD='use-a-secret-store'
export REALTIME_HBASE_ZOOKEEPER_QUORUM='zk-1,zk-2,zk-3'
export REALTIME_DORIS_FE_NODES='doris-fe:8030'
export REALTIME_DORIS_DATABASE='realtime_warehouse'
```

密码可以使用 JVM 属性传入，但不要把带密码的命令写入脚本、Shell 历史或提交记录。

## 2. 查询服务配置

`realtime-publisher/src/main/resources/application.properties` 默认监听 `8070`，并读取 Spring 配置：

| 配置项 | 默认值 |
| --- | --- |
| `server.port` | `8070` |
| `DORIS_JDBC_URL` | `jdbc:mysql://localhost:9030/realtime_warehouse` |
| `DORIS_JDBC_USERNAME` | `root` |
| `DORIS_JDBC_PASSWORD` | 空 |

示例：

```bash
export DORIS_JDBC_URL='jdbc:mysql://doris-fe:9030/realtime_warehouse'
export DORIS_JDBC_USERNAME='warehouse_reader'
export DORIS_JDBC_PASSWORD='use-a-secret-store'
```

Flink Sink 使用 Doris FE 的 `8030` HTTP 地址；发布服务使用 Doris 的 `9030` MySQL 协议地址。两者端口用途不同，不要混填。

## 3. 上游配置表

DIM 和 DWD 的动态分流依赖 MySQL `gmall_config` 库：

- `table_process_dim`：维度源表、HBase 目标表、列族和行键；
- `table_process_dwd`：源表、变更类型、输出字段和 Kafka 目标主题。

代码只负责读取这些配置，没有在仓库中提供建库建表 SQL 或初始化数据。缺少配置时，相关消息会被过滤或无法写入目标表。

## 4. Flink 状态和位点

`BaseApp` 与 `BaseSQLApp` 都启用 60 秒 checkpoint、5 分钟超时、取消任务后保留 checkpoint，并使用 `HashMapStateBackend`。`BaseApp` 会在根路径后追加作业标识，`BaseSQLApp` 直接使用配置的根路径；多个 SQL 作业共用路径时应在部署层面单独规划。路径必须对运行 TaskManager 可写。

Kafka Source 默认从最新位点开始。需要从历史时间回放时，必须显式设置 `kafka.startup.mode=timestamp` 和 `kafka.startup.timestamp`，并为回放使用独立 group ID。
