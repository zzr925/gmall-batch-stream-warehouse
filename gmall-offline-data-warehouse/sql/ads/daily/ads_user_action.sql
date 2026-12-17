-- Source: bin/dws_to_ads.sh | Task: ads_user_action
-- Required Hive variables: app, dt

drop table if exists ${hivevar:app}.stage_ads_user_action;
create table ${hivevar:app}.stage_ads_user_action like ${hivevar:app}.ads_user_action
location '/warehouse/gmall/tmp/stage_ads_user_action/${hivevar:dt}';

insert overwrite table ${hivevar:app}.stage_ads_user_action
select * from ${hivevar:app}.ads_user_action where dt <> '${hivevar:dt}'
union
select
    '${hivevar:dt}' dt,
    home_count,
    good_detail_count,
    cart_count,
    order_count,
    payment_count
from
(
    select
        1 recent_days,
        sum(if(page_id='home',1,0)) home_count,
        sum(if(page_id='good_detail',1,0)) good_detail_count
    from ${hivevar:app}.dws_traffic_page_visitor_page_view_1d
    where dt='${hivevar:dt}'
    and page_id in ('home','good_detail')
)page
join
(
    select
        1 recent_days,
        count(*) cart_count
    from ${hivevar:app}.dws_trade_user_cart_add_1d
    where dt='${hivevar:dt}'
)cart
on page.recent_days=cart.recent_days
join
(
    select
        1 recent_days,
        count(*) order_count
    from ${hivevar:app}.dws_trade_user_order_1d
    where dt='${hivevar:dt}'
)ord
on page.recent_days=ord.recent_days
join
(
    select
        1 recent_days,
        count(*) payment_count
    from ${hivevar:app}.dws_trade_user_payment_1d
    where dt='${hivevar:dt}'
)pay
on page.recent_days=pay.recent_days;

insert overwrite table ${hivevar:app}.ads_user_action
select * from ${hivevar:app}.stage_ads_user_action;

drop table if exists ${hivevar:app}.stage_ads_user_action;
