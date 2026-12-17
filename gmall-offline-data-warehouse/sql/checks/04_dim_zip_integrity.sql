-- Check SCD Type 2 integrity on dim_user_zip. Each result should be zero.
-- Required Hive variables: app, dt

SELECT 'dim_user_zip_null_id' AS check_name, COUNT(1) AS failed_records
FROM ${hivevar:app}.dim_user_zip
WHERE dt = '9999-12-31' AND id IS NULL
UNION ALL
SELECT 'dim_user_zip_duplicate_active_id', COUNT(1)
FROM (
  SELECT id
  FROM ${hivevar:app}.dim_user_zip
  WHERE dt = '9999-12-31'
  GROUP BY id
  HAVING COUNT(1) > 1
) dup_active
UNION ALL
SELECT 'dim_user_zip_invalid_date_range', COUNT(1)
FROM ${hivevar:app}.dim_user_zip
WHERE start_date > end_date
UNION ALL
SELECT 'dim_user_zip_overlapping_intervals', COUNT(1)
FROM ${hivevar:app}.dim_user_zip a
JOIN ${hivevar:app}.dim_user_zip b
  ON a.id = b.id
 AND a.start_date < b.start_date
 AND a.end_date >= b.start_date;
