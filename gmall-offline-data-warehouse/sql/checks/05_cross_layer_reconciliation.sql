-- Cross-layer daily order count and GMV reconciliation from ODS to ADS.
-- Required Hive variables: app, dt

SELECT 'ods_order_info_inc' AS layer_source,
       COUNT(DISTINCT data.id) AS order_count,
       CAST(COALESCE(SUM(data.total_amount), 0) AS DECIMAL(20, 2)) AS order_total_amount
FROM ${hivevar:app}.ods_order_info_inc
WHERE dt = '${hivevar:dt}'
  AND type IN ('insert', 'bootstrap-insert')
UNION ALL
SELECT 'dwd_trade_order_detail_inc',
       COUNT(DISTINCT order_id),
       CAST(COALESCE(SUM(split_total_amount), 0) AS DECIMAL(20, 2))
FROM ${hivevar:app}.dwd_trade_order_detail_inc
WHERE dt = '${hivevar:dt}'
UNION ALL
SELECT 'dws_trade_province_order_1d',
       COALESCE(SUM(order_count_1d), 0),
       CAST(COALESCE(SUM(order_total_amount_1d), 0) AS DECIMAL(20, 2))
FROM ${hivevar:app}.dws_trade_province_order_1d
WHERE dt = '${hivevar:dt}'
UNION ALL
SELECT 'ads_order_by_province_recent_1d',
       COALESCE(SUM(order_count), 0),
       CAST(COALESCE(SUM(order_total_amount), 0) AS DECIMAL(20, 2))
FROM ${hivevar:app}.ads_order_by_province
WHERE dt = '${hivevar:dt}'
  AND recent_days = 1;
