-- Source: bin/load_dim_date.sh | Task: dim_date
-- Required Hive variables: app

INSERT OVERWRITE TABLE ${hivevar:app}.dim_date
SELECT
    date_id,
    week_id,
    week_day,
    day,
    month,
    quarter,
    year,
    is_workday,
    holiday_id
FROM ${hivevar:app}.tmp_dim_date_info;
