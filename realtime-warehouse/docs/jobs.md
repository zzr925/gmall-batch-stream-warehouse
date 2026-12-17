# 作业说明

所有作业都以 Java `main` 方法作为入口。默认并行度为 4，可通过 `-Dflink.parallelism=<n>` 覆盖。`main` 方法传入的第一个端口是 Flink REST 端口，不是业务服务端口；同一台机器本地运行多个作业时需要保持端口不冲突。

## 1. DIM 作业

| 入口类 | REST 端口 | 消费 | 输出 |
| --- | ---: | --- | --- |
| `io.github.zzr20.realtimewarehouse.dim.app.DimApp` | 10001 | `topic_db`、MySQL `gmall_config.table_process_dim` | HBase 维度表、Redis 缓存失效 |

`DimApp` 的维度配置流使用 MySQL CDC 初始快照，之后继续消费配置变更。配置流固定使用单并行度，以保持配置变更顺序。

## 2. DWD 作业

### 原始流分流

| 入口类 | REST 端口 | 输入 | 输出 |
| --- | ---: | --- | --- |
| `io.github.zzr20.realtimewarehouse.dwd.log.split.app.DwdBaseLog` | 10011 | `topic_log` | `dwd_traffic_start`、`dwd_traffic_err`、`dwd_traffic_page`、`dwd_traffic_action`、`dwd_traffic_display` |
| `io.github.zzr20.realtimewarehouse.dwd.db.split.app.DwdBaseDb` | 10019 | `topic_db`、MySQL `gmall_config.table_process_dwd` | 按 `sink_table` 配置写入 DWD Kafka 主题 |

`DwdBaseDb` 以 `source_table + source_type` 查找配置，未配置的数据库变更会被丢弃。配置表中的 `sink_table` 就是 Kafka 输出主题名。

### 业务事实

| 入口类 | REST 端口 | 输入 | 输出 |
| --- | ---: | --- | --- |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdInteractionCommentInfo` | 10012 | `topic_db`、HBase `dim_base_dic` | `dwd_interaction_comment_info` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeCartAdd` | 10013 | `topic_db` | `dwd_trade_cart_add` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderDetail` | 10014 | `topic_db` | `dwd_trade_order_detail` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderCancelDetail` | 10015 | `topic_db`、`dwd_trade_order_detail` | `dwd_trade_order_cancel` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderPaySucDetail` | 10016 | `topic_db`、`dwd_trade_order_detail` | `dwd_trade_order_payment_success` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderRefund` | 10017 | `topic_db` | `dwd_trade_order_refund` |
| `io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeRefundPaySucDetail` | 10018 | `topic_db` | `dwd_trade_refund_payment_success` |

订单明细作业会关联订单、订单明细、活动和优惠券关联数据；支付成功作业使用订单明细与支付事件的区间关联；取消订单作业使用下单明细与订单状态变更的关联。具体过滤条件和字段以对应类中的 SQL 为准。

## 3. DWS 作业

| 入口类 | REST 端口 | 消费主题 | 窗口 | Doris 表 |
| --- | ---: | --- | --- | --- |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficSourceKeywordPageViewWindow` | 10021 | `dwd_traffic_page` | 事件时间，10 秒，5 秒 watermark | `dws_traffic_source_keyword_page_view_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficVcChArIsNewPageViewWindow` | 10022 | `dwd_traffic_page` | 事件时间，10 秒 | `dws_traffic_vc_ch_ar_is_new_page_view_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficHomeDetailPageViewWindow` | 10023 | `dwd_traffic_page` | 事件时间，10 秒 | `dws_traffic_home_detail_page_view_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsUserUserLoginWindow` | 10024 | `dwd_traffic_page` | 事件时间，10 秒 | `dws_user_user_login_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTradeCartAddUuWindow` | 10026 | `dwd_trade_cart_add` | 事件时间，10 秒 | `dws_trade_cart_add_uu_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTradeProvinceOrderWindow` | 10020 | `dwd_trade_order_detail` | 处理时间，10 秒 | `dws_trade_province_order_window` |
| `io.github.zzr20.realtimewarehouse.dws.app.DwsTradeSkuOrderWindow` | 10029 | `dwd_trade_order_detail` | 处理时间，10 秒 | `dws_trade_sku_order_window` |

省份下单作业异步查询 `dim_base_province`；SKU 下单作业异步查询商品、品牌和品类维度。二者都对重复明细做短时间状态去重，并通过撤销上一条金额的方式处理更新。

## 4. Kafka 消费参数

每个作业默认使用代码中传入的 group ID，例如 `dwd_base_log`、`dws_trade_sku_order_window`。设置 `-Dkafka.group.id=<id>` 可以覆盖当前 JVM 中所有作业的 group ID，不建议让多个独立作业共用同一个 group。

默认消费起始位点为 `latest`：

```bash
-Dkafka.startup.mode=latest
```

按时间戳启动时使用毫秒时间戳：

```bash
-Dkafka.startup.mode=timestamp \
-Dkafka.startup.timestamp=1704067200000
```

`-Dkafka.bounded=true` 会把 Kafka Source 设置为有界源，适合测试或回放，不适合常驻实时任务。
