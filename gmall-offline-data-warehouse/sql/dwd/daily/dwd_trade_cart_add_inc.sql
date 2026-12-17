-- Source: bin/ods_to_dwd.sh | Task: dwd_trade_cart_add_inc
-- Required Hive variables: app, dt

insert overwrite table ${hivevar:app}.dwd_trade_cart_add_inc partition (dt = '${hivevar:dt}')
select data.id,
       data.user_id,
       data.sku_id,
       from_unixtime(ts, 'yyyy-MM-dd')                                                            date_id,
       from_unixtime(ts, 'yyyy-MM-dd HH:mm:ss')                                                   create_time,
       if(type = 'insert', data.sku_num, cast(data.sku_num as int) - cast(old['sku_num'] as int)) sku_num
from ${hivevar:app}.ods_cart_info_inc
where dt = '${hivevar:dt}'
  and (type = 'insert'
    or (type = 'update' and old['sku_num'] is not null and cast(data.sku_num as int) > cast(old['sku_num'] as int)));
