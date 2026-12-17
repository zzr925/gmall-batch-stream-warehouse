-- Source: bin/dws_to_ads.sh | Task: ads_order_continuously_user_count
-- Required Hive variables: app, dt

drop table if exists ${hivevar:app}.stage_ads_order_continuously_user_count;
create table ${hivevar:app}.stage_ads_order_continuously_user_count like ${hivevar:app}.ads_order_continuously_user_count
location '/warehouse/gmall/tmp/stage_ads_order_continuously_user_count/${hivevar:dt}';

insert overwrite table ${hivevar:app}.stage_ads_order_continuously_user_count
select * from ${hivevar:app}.ads_order_continuously_user_count where dt <> '${hivevar:dt}'
union
select
    '${hivevar:dt}',
    7,
    count(distinct(user_id))
from
(
    select
        user_id,
        datediff(lead(dt,2,'9999-12-31') over(partition by user_id order by dt),dt) diff
    from ${hivevar:app}.dws_trade_user_order_1d
    where dt>=date_add('${hivevar:dt}',-6)
)t1
where diff=2;

insert overwrite table ${hivevar:app}.ads_order_continuously_user_count
select * from ${hivevar:app}.stage_ads_order_continuously_user_count;

drop table if exists ${hivevar:app}.stage_ads_order_continuously_user_count;
