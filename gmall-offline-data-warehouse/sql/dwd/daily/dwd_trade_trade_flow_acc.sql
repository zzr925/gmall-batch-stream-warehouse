-- Source: bin/ods_to_dwd.sh | Task: dwd_trade_trade_flow_acc
-- Required Hive variables: app, dt

set hive.exec.dynamic.partition.mode=nonstrict;
drop table if exists ${hivevar:app}.stage_dwd_trade_trade_flow_acc;
create table ${hivevar:app}.stage_dwd_trade_trade_flow_acc like ${hivevar:app}.dwd_trade_trade_flow_acc
location '/warehouse/gmall/tmp/stage_dwd_trade_trade_flow_acc/${hivevar:dt}';

insert overwrite table ${hivevar:app}.stage_dwd_trade_trade_flow_acc partition(dt)
select
    oi.order_id,
    user_id,
    province_id,
    order_date_id,
    order_time,
    nvl(oi.payment_date_id,pi.payment_date_id),
    nvl(oi.payment_time,pi.payment_time),
    nvl(oi.finish_date_id,log.finish_date_id),
    nvl(oi.finish_time,log.finish_time),
    order_original_amount,
    order_activity_amount,
    order_coupon_amount,
    order_total_amount,
    nvl(oi.payment_amount,pi.payment_amount),
    nvl(nvl(oi.finish_date_id,log.finish_date_id),'9999-12-31')
from
(
    select
        order_id,
        user_id,
        province_id,
        order_date_id,
        order_time,
        payment_date_id,
        payment_time,
        finish_date_id,
        finish_time,
        order_original_amount,
        order_activity_amount,
        order_coupon_amount,
        order_total_amount,
        payment_amount
    from ${hivevar:app}.dwd_trade_trade_flow_acc
    -- Rebuild current-day inserts from ODS only, including on a second engine pass.
    -- Older orders closed today may already have moved out of the open partition.
    where dt in ('9999-12-31', '${hivevar:dt}')
      and order_date_id < '${hivevar:dt}'
    union all
    select
        data.id,
        data.user_id,
        data.province_id,
        date_format(data.create_time,'yyyy-MM-dd') order_date_id,
        data.create_time,
        null payment_date_id,
        null payment_time,
        null finish_date_id,
        null finish_time,
        data.original_total_amount,
        data.activity_reduce_amount,
        data.coupon_reduce_amount,
        data.total_amount,
        null payment_amount
    from ${hivevar:app}.ods_order_info_inc
    where dt='${hivevar:dt}'
    and type='insert'
)oi
left join
(
    select
        data.order_id,
        date_format(data.callback_time,'yyyy-MM-dd') payment_date_id,
        data.callback_time payment_time,
        data.total_amount payment_amount
    from ${hivevar:app}.ods_payment_info_inc
    where dt='${hivevar:dt}'
    and type='update'
    and array_contains(map_keys(old),'payment_status')
    and data.payment_status='1602'
)pi
on oi.order_id=pi.order_id
left join
(
    select
        data.order_id,
        date_format(data.create_time,'yyyy-MM-dd') finish_date_id,
        data.create_time finish_time
    from ${hivevar:app}.ods_order_status_log_inc
    where dt='${hivevar:dt}'
    and type='insert'
    and data.order_status='1004'
)log
on oi.order_id=log.order_id;

insert overwrite table ${hivevar:app}.dwd_trade_trade_flow_acc partition(dt)
select * from ${hivevar:app}.stage_dwd_trade_trade_flow_acc;

drop table if exists ${hivevar:app}.stage_dwd_trade_trade_flow_acc;
