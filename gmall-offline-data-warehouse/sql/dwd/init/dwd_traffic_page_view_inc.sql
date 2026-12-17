-- Source: bin/ods_to_dwd_init.sh | Task: dwd_traffic_page_view_inc
-- Required Hive variables: app, dt

set hive.cbo.enable=false;
insert overwrite table ${hivevar:app}.dwd_traffic_page_view_inc partition (dt='${hivevar:dt}')
select
    common.ar province_id,
    common.ba brand,
    common.ch channel,
    common.is_new is_new,
    common.md model,
    common.mid mid_id,
    common.os operate_system,
    common.uid user_id,
    common.vc version_code,
    page.item page_item,
    page.item_type page_item_type,
    page.last_page_id,
    page.page_id,
    page.from_pos_id,
    page.from_pos_seq,
    page.refer_id,
    from_unixtime(cast(ts / 1000 as bigint), 'yyyy-MM-dd') date_id,
    from_unixtime(cast(ts / 1000 as bigint), 'yyyy-MM-dd HH:mm:ss') view_time,
    common.sid session_id,
    cast(page.during_time as bigint) during_time
from ${hivevar:app}.ods_log_inc
where dt='${hivevar:dt}'
and page is not null;
set hive.cbo.enable=true;
