-- Source: bin/dws_to_ads.sh | Task: ads_order_to_pay_interval_avg
-- Required Hive variables: app, dt

drop table if exists ${hivevar:app}.stage_ads_order_to_pay_interval_avg;
create table ${hivevar:app}.stage_ads_order_to_pay_interval_avg like ${hivevar:app}.ads_order_to_pay_interval_avg
location '/warehouse/gmall/tmp/stage_ads_order_to_pay_interval_avg/${hivevar:dt}';

insert overwrite table ${hivevar:app}.stage_ads_order_to_pay_interval_avg
select * from ${hivevar:app}.ads_order_to_pay_interval_avg where dt <> '${hivevar:dt}'
union
select
    '${hivevar:dt}',
    cast(avg(to_unix_timestamp(payment_time)-to_unix_timestamp(order_time)) as bigint)
from ${hivevar:app}.dwd_trade_trade_flow_acc
where dt in ('9999-12-31','${hivevar:dt}')
and payment_date_id='${hivevar:dt}';

insert overwrite table ${hivevar:app}.ads_order_to_pay_interval_avg
select * from ${hivevar:app}.stage_ads_order_to_pay_interval_avg;

drop table if exists ${hivevar:app}.stage_ads_order_to_pay_interval_avg;
