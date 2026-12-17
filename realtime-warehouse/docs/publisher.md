# 发布服务说明

`realtime-publisher` 是一个 Spring Boot 2.7 查询服务，使用 MyBatis 通过 Doris 的 MySQL 协议读取 DWS 表，返回百度 Sugar 可直接消费的 JSON 结构。

## 1. 服务配置

默认配置位于 [`application.properties`](../realtime-publisher/src/main/resources/application.properties)：

```properties
server.port=8070
spring.datasource.url=${DORIS_JDBC_URL:jdbc:mysql://localhost:9030/realtime_warehouse}
spring.datasource.username=${DORIS_JDBC_USERNAME:root}
spring.datasource.password=${DORIS_JDBC_PASSWORD:}
```

建议用环境变量覆盖默认值，不要修改源码提交真实密码。

## 2. 接口

### `GET /gmv`

请求：

```text
/gmv?date=20240101
```

SQL 查询 `dws_trade_province_order_window` 指定日期分区的 `order_amount` 总和。响应示例：

```json
{"status":0,"data":12345.67}
```

省略 `date` 时使用服务所在机器的当前日期，格式为 `yyyyMMdd`。

### `GET /province`

请求：

```text
/province?date=20240101
```

按省份汇总 `dws_trade_province_order_window.order_amount`，返回 Sugar 地图需要的 `mapData`：

```json
{"status":0,"data":{"mapData":[{"name":"北京","value":123.45}],"valueName":"交易额"}}
```

### `GET /ch`

请求：

```text
/ch?date=20240101&limit=10
```

按渠道汇总 `dws_traffic_vc_ch_ar_is_new_page_view_window.uv_ct`，按 UV 倒序取前 `limit` 条，返回 Sugar 柱状图结构：

```json
{"status":0,"data":{"categories":["app"],"series":[{"name":"渠道","data":[100]}]}}
```

`limit` 默认值为 10。控制器当前没有统一的参数错误响应和异常包装，非法日期或 Doris 查询异常会由 Spring Boot 默认错误处理接管。

## 3. 与 Sugar 的连接

Sugar 只需要访问 `realtime-publisher` 暴露的 HTTP 地址，不需要访问 Doris。若使用内网穿透，应只转发 `8070` 端口，并限制访问来源；不要把 Doris `9030` 端口暴露到公网。

## 4. 数据依赖

| 接口 | Doris 表 |
| --- | --- |
| `/gmv` | `dws_trade_province_order_window` |
| `/province` | `dws_trade_province_order_window` |
| `/ch` | `dws_traffic_vc_ch_ar_is_new_page_view_window` |

API 查询的是 Doris 的动态分区。没有对应日期分区数据时，结果可能为空或返回空数组，这是上游 DWS 尚未产出的数据问题。
