# 架构说明

## 1. 分层关系

项目只有实时链路中的 DIM、DWD、DWS 三层：

| 层 | 作用 | 主要输出 |
| --- | --- | --- |
| DIM | 根据配置表识别维度表，创建或删除 HBase 表，写入维度数据 | HBase `realtime_warehouse` 命名空间 |
| DWD | 清洗原始日志和 MySQL 变更，拆分成可复用的事实主题 | Kafka `dwd_*` 主题 |
| DWS | 按事件或处理时间做 10 秒窗口聚合，必要时异步查询 HBase 维度 | Doris `dws_*_window` 表 |

项目没有单独的 ODS 或 ADS 代码。`topic_log`、`topic_db` 是实时链路的输入，Doris 表同时承担明细聚合结果和报表查询数据源的角色。

```mermaid
flowchart TB
  subgraph input[输入]
    log["Kafka topic_log"]
    db["Kafka topic_db"]
    cfg_dim["MySQL gmall_config.table_process_dim"]
    cfg_dwd["MySQL gmall_config.table_process_dwd"]
  end
  subgraph process[实时处理]
    log_dwd["DwdBaseLog"]
    db_dwd["DwdBaseDb"]
    dim_app["DimApp"]
    facts["DWD 事实作业"]
    windows["DWS 窗口作业"]
  end
  subgraph store[存储]
    hbase["HBase 维度表"]
    redis["Redis 维度缓存"]
    doris["Apache Doris"]
  end
  log --> log_dwd --> facts
  db --> db_dwd --> facts
  db --> dim_app
  cfg_dim --> dim_app
  cfg_dwd --> db_dwd
  dim_app --> hbase
  hbase --> windows
  redis <--> hbase
  facts --> windows --> doris
```

## 2. 输入主题

### `topic_log`

`DwdBaseLog` 接收用户行为日志，处理 `common`、`page`、`start`、`err`、`actions` 和 `displays` 字段。页面日志中的动作和曝光数组会被拆成单条消息；设备首次访问日期也会在状态中修正，用于判断新老访客。

输出主题：

| 主题 | 内容 |
| --- | --- |
| `dwd_traffic_start` | 启动日志 |
| `dwd_traffic_err` | 错误日志 |
| `dwd_traffic_page` | 页面浏览 |
| `dwd_traffic_action` | 页面动作 |
| `dwd_traffic_display` | 商品或营销曝光 |

### `topic_db`

`DwdBaseDb` 读取 Maxwell/Debezium 风格的数据库变更消息，并从 `gmall_config.table_process_dwd` 加载路由配置。配置使用 `source_table + source_type` 作为匹配键，决定保留字段和输出主题。

维度作业 `DimApp` 同样读取 `topic_db`，但由 `gmall_config.table_process_dim` 决定哪些表进入 HBase。维度配置发生新增、修改或删除时，作业会同步创建、重建或删除 HBase 表，并清理对应 Redis 缓存。

## 3. DWS 时间语义

所有 DWS 作业的窗口长度都是 10 秒，但时间语义不同：

| 作业 | 时间语义 | 维度关联 |
| --- | --- | --- |
| 搜索词页面浏览 | 事件时间，5 秒 watermark | 无 |
| 版本/渠道/地区/新老访客页面浏览 | 事件时间 | 无 |
| 首页和商品详情页浏览 | 事件时间 | 无 |
| 用户登录 | 事件时间 | 无 |
| 加购独立用户 | 事件时间 | 无 |
| SKU 下单 | 处理时间 | 异步查询商品、品牌和品类维度 |
| 省份下单 | 处理时间 | 异步查询省份维度 |

SKU 下单和省份下单作业会按业务明细 ID 做短 TTL 去重，并把上一条金额写成负数，再写入当前记录，依靠 Doris 的聚合模型修正更新结果。Doris Sink 的两阶段提交在公共工具和搜索词 SQL 作业中都被关闭，部署时应按“可重试的流式导入”理解其交付语义。

## 4. 维度存储

HBase 默认命名空间为 `realtime_warehouse`。`DimApp` 从 `gmall_config.table_process_dim` 读取：

- `source_table`：源 MySQL 表名；
- `sink_table`：HBase 表名；
- `sink_columns`：保留的字段；
- `sink_family`：列族；
- `sink_row_key`：行键字段。

DWS 通过 `DimAsyncFunction` 查询 HBase，并使用 Redis 缓存热点维度。维度更新或删除时，`HBaseSinkFunction` 会删除对应缓存键。

## 5. Doris 表

`sql/doris/schema.sql` 创建 7 张表：

```text
dws_traffic_source_keyword_page_view_window
dws_traffic_vc_ch_ar_is_new_page_view_window
dws_traffic_home_detail_page_view_window
dws_user_user_login_window
dws_trade_cart_add_uu_window
dws_trade_sku_order_window
dws_trade_province_order_window
```

表按 `cur_date` 做动态分区，默认保留未来 3 天的动态分区，副本数为 1，分桶数为 10。执行建表脚本前应确认 Doris 版本和集群副本设置是否适用；脚本包含 `drop table if exists`，重复执行会删除已有表定义及数据。
