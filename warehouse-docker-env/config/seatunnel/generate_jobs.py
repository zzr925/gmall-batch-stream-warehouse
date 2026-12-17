#!/usr/bin/env python3
"""Generate SeaTunnel 2.3.x HOCON job configs for offline import, export, and Kafka archival."""

import argparse
from pathlib import Path
from typing import Dict, List, Tuple

IMPORT_TABLES: Dict[str, List[str]] = {
    "activity_info": [
        "id", "activity_name", "activity_type", "activity_desc",
        "start_time", "end_time", "create_time", "operate_time",
    ],
    "activity_rule": [
        "id", "activity_id", "activity_type", "condition_amount", "condition_num",
        "benefit_amount", "benefit_discount", "benefit_level", "create_time", "operate_time",
    ],
    "base_category1": ["id", "name", "create_time", "operate_time"],
    "base_category2": ["id", "name", "category1_id", "create_time", "operate_time"],
    "base_category3": ["id", "name", "category2_id", "create_time", "operate_time"],
    "base_dic": ["dic_code", "dic_name", "parent_code", "create_time", "operate_time"],
    "base_province": [
        "id", "name", "region_id", "area_code", "iso_code", "iso_3166_2",
        "create_time", "operate_time",
    ],
    "base_region": ["id", "region_name", "create_time", "operate_time"],
    "base_trademark": ["id", "tm_name", "logo_url", "create_time", "operate_time"],
    "cart_info": [
        "id", "user_id", "sku_id", "cart_price", "sku_num", "img_url", "sku_name",
        "is_checked", "create_time", "operate_time", "is_ordered", "order_time",
    ],
    "coupon_info": [
        "id", "coupon_name", "coupon_type", "condition_amount", "condition_num",
        "activity_id", "benefit_amount", "benefit_discount", "create_time",
        "range_type", "limit_num", "taken_count", "start_time", "end_time",
        "operate_time", "expire_time", "range_desc",
    ],
    "sku_attr_value": [
        "id", "attr_id", "value_id", "sku_id", "attr_name", "value_name",
        "create_time", "operate_time",
    ],
    "sku_info": [
        "id", "spu_id", "price", "sku_name", "sku_desc", "weight", "tm_id",
        "category3_id", "sku_default_img", "is_sale", "create_time", "operate_time",
    ],
    "sku_sale_attr_value": [
        "id", "sku_id", "spu_id", "sale_attr_value_id", "sale_attr_id",
        "sale_attr_name", "sale_attr_value_name", "create_time", "operate_time",
    ],
    "spu_info": [
        "id", "spu_name", "description", "category3_id", "tm_id",
        "create_time", "operate_time",
    ],
    "promotion_pos": [
        "id", "pos_location", "pos_type", "promotion_type",
        "create_time", "operate_time",
    ],
    "promotion_refer": ["id", "refer_name", "create_time", "operate_time"],
}

EXPORT_TABLES: Dict[str, Tuple[List[Tuple[str, str]], List[str]]] = {
    "ads_traffic_stats_by_channel": (
        [
            ("dt", "string"), ("recent_days", "bigint"), ("channel", "string"),
            ("uv_count", "bigint"), ("avg_duration_sec", "bigint"),
            ("avg_page_count", "bigint"), ("sv_count", "bigint"),
            ("bounce_rate", "decimal(16, 2)"),
        ],
        ["dt", "recent_days", "channel"],
    ),
    "ads_page_path": (
        [("dt", "string"), ("source", "string"), ("target", "string"), ("path_count", "bigint")],
        ["dt", "source", "target"],
    ),
    "ads_user_change": (
        [("dt", "string"), ("user_churn_count", "bigint"), ("user_back_count", "bigint")],
        ["dt"],
    ),
    "ads_user_retention": (
        [
            ("dt", "string"), ("create_date", "string"), ("retention_day", "int"),
            ("retention_count", "bigint"), ("new_user_count", "bigint"),
            ("retention_rate", "decimal(16, 2)"),
        ],
        ["dt", "create_date", "retention_day"],
    ),
    "ads_user_stats": (
        [
            ("dt", "string"), ("recent_days", "bigint"),
            ("new_user_count", "bigint"), ("active_user_count", "bigint"),
        ],
        ["dt", "recent_days"],
    ),
    "ads_user_action": (
        [
            ("dt", "string"), ("home_count", "bigint"), ("good_detail_count", "bigint"),
            ("cart_count", "bigint"), ("order_count", "bigint"), ("payment_count", "bigint"),
        ],
        ["dt"],
    ),
    "ads_new_order_user_stats": (
        [("dt", "string"), ("recent_days", "bigint"), ("new_order_user_count", "bigint")],
        ["dt", "recent_days"],
    ),
    "ads_order_continuously_user_count": (
        [
            ("dt", "string"), ("recent_days", "bigint"),
            ("order_continuously_user_count", "bigint"),
        ],
        ["dt", "recent_days"],
    ),
    "ads_repeat_purchase_by_tm": (
        [
            ("dt", "string"), ("recent_days", "bigint"), ("tm_id", "string"),
            ("tm_name", "string"), ("order_repeat_rate", "decimal(16, 2)"),
        ],
        ["dt", "recent_days", "tm_id"],
    ),
    "ads_order_stats_by_tm": (
        [
            ("dt", "string"), ("recent_days", "bigint"), ("tm_id", "string"),
            ("tm_name", "string"), ("order_count", "bigint"), ("order_user_count", "bigint"),
        ],
        ["dt", "recent_days", "tm_id"],
    ),
    "ads_order_stats_by_cate": (
        [
            ("dt", "string"), ("recent_days", "bigint"),
            ("category1_id", "string"), ("category1_name", "string"),
            ("category2_id", "string"), ("category2_name", "string"),
            ("category3_id", "string"), ("category3_name", "string"),
            ("order_count", "bigint"), ("order_user_count", "bigint"),
        ],
        ["dt", "recent_days", "category1_id", "category2_id", "category3_id"],
    ),
    "ads_sku_cart_num_top3_by_cate": (
        [
            ("dt", "string"),
            ("category1_id", "string"), ("category1_name", "string"),
            ("category2_id", "string"), ("category2_name", "string"),
            ("category3_id", "string"), ("category3_name", "string"),
            ("sku_id", "string"), ("sku_name", "string"),
            ("cart_num", "bigint"), ("rk", "bigint"),
        ],
        ["dt", "category1_id", "category2_id", "category3_id", "sku_id"],
    ),
    "ads_sku_favor_count_top3_by_tm": (
        [
            ("dt", "string"), ("tm_id", "string"), ("tm_name", "string"),
            ("sku_id", "string"), ("sku_name", "string"),
            ("favor_count", "bigint"), ("rk", "bigint"),
        ],
        ["dt", "tm_id", "sku_id"],
    ),
    "ads_order_to_pay_interval_avg": (
        [("dt", "string"), ("order_to_pay_interval_avg", "bigint")],
        ["dt"],
    ),
    "ads_order_by_province": (
        [
            ("dt", "string"), ("recent_days", "bigint"), ("province_id", "string"),
            ("province_name", "string"), ("area_code", "string"), ("iso_code", "string"),
            ("iso_code_3166_2", "string"), ("order_count", "bigint"),
            ("order_total_amount", "decimal(16, 2)"),
        ],
        ["dt", "recent_days", "province_id"],
    ),
    "ads_coupon_stats": (
        [
            ("dt", "string"), ("coupon_id", "string"), ("coupon_name", "string"),
            ("used_count", "bigint"), ("used_user_count", "bigint"),
        ],
        ["dt", "coupon_id"],
    ),
}

INC_DB_TABLES = [
    "cart_info", "comment_info", "coupon_use", "favor_info", "order_detail",
    "order_detail_activity", "order_detail_coupon", "order_info",
    "order_refund_info", "order_status_log", "payment_info", "refund_payment",
    "user_info",
]


def render_import_conf(table: str, cols: List[str], mysql_user: str, mysql_password: str, hdfs_fs: str) -> str:
    col_sql = ", ".join(f"`{c}`" for c in cols)
    return f"""env {{
  parallelism = 1
  job.mode = "BATCH"
}}

source {{
  Jdbc {{
    url = "jdbc:mysql://mysql:3306/gmall?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "{mysql_user}"
    password = "{mysql_password}"
    query = "SELECT {col_sql} FROM gmall.{table}"
  }}
}}

sink {{
  HdfsFile {{
    fs.defaultFS = "{hdfs_fs}"
    path = "${{target_dir}}"
    file_format_type = "text"
    field_delimiter = "\\t"
    row_delimiter = "\\n"
    compress_codec = "none"
    encoding = "UTF-8"
    have_partition = false
  }}
}}
"""


def render_export_conf(
    table: str,
    schema_cols: List[Tuple[str, str]],
    pks: List[str],
    mysql_user: str,
    mysql_password: str,
    hdfs_fs: str,
) -> str:
    fields_block = "\n".join(f'        {name} = "{dtype}"' for name, dtype in schema_cols)
    pk_list = ", ".join(f'"{pk}"' for pk in pks)
    return f"""env {{
  parallelism = 1
  job.mode = "BATCH"
}}

source {{
  HdfsFile {{
    fs.defaultFS = "{hdfs_fs}"
    path = "${{export_dir}}"
    file_format_type = "text"
    field_delimiter = "\\t"
    null_format = "\\\\N"
    encoding = "UTF-8"
    schema = {{
      fields {{
{fields_block}
      }}
    }}
  }}
}}

sink {{
  Jdbc {{
    url = "jdbc:mysql://mysql:3306/gmall_report?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8&rewriteBatchedStatements=true"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "{mysql_user}"
    password = "{mysql_password}"
    generate_sink_sql = true
    database = "gmall_report"
    table = "{table}"
    primary_keys = [{pk_list}]
    enable_upsert = true
    batch_size = 1000
  }}
}}
"""


def render_archive_log_conf(hdfs_fs: str) -> str:
    return f"""env {{
  parallelism = 1
  job.mode = "BATCH"
}}

source {{
  Kafka {{
    topic = "topic_log"
    bootstrap.servers = "kafka1:29092,kafka2:29092,kafka3:29092"
    consumer.group = "seatunnel_hdfs_log_archive"
    start_mode = "earliest"
    kafka.config = {{
      "isolation.level" = "read_committed"
    }}
    format = "text"
    field_delimiter = "\\r"
    schema = {{
      fields {{
        raw_json = "string"
      }}
    }}
    plugin_output = "raw_log"
  }}
}}

transform {{
  Sql {{
    plugin_input = "raw_log"
    plugin_output = "dated_log"
    query = \"\"\"
        SELECT
          FROM_UNIXTIME(CAST(CAST(REGEXP_SUBSTR(raw_json, '"ts" *: *([0-9]+)', 1, 1, 'c', 1) AS BIGINT) / 1000 AS BIGINT), 'yyyy-MM-dd', 'UTC+8') AS event_dt,
          raw_json
        FROM raw_log
    \"\"\"
  }}
  Sql {{
    plugin_input = "dated_log"
    plugin_output = "filtered_log"
    query = \"\"\"
      SELECT raw_json FROM dated_log
      WHERE event_dt = '${{do_date}}'
    \"\"\"
  }}
}}

sink {{
  # compress_codec = "none" is intentional: SeaTunnel 2.3.11 HdfsFile text sink supports only none/lzo,
  # and uncompressed UTF-8 text is directly readable by Hive TextInputFormat / JsonSerDe.
  HdfsFile {{
    plugin_input = "filtered_log"
    fs.defaultFS = "{hdfs_fs}"
    path = "/origin_data/gmall/log/topic_log/${{do_date}}"
    file_format_type = "text"
    row_delimiter = "\\n"
    compress_codec = "none"
    encoding = "UTF-8"
    have_partition = false
  }}
}}
"""


def render_archive_db_conf(hdfs_fs: str) -> str:
    table_in_clause = ", ".join(f"'{t}'" for t in INC_DB_TABLES)
    return f"""env {{
  parallelism = 1
  job.mode = "BATCH"
}}

source {{
  Kafka {{
    topic = "topic_db"
    bootstrap.servers = "kafka1:29092,kafka2:29092,kafka3:29092"
    consumer.group = "seatunnel_hdfs_db_archive"
    start_mode = "earliest"
    kafka.config = {{
      "isolation.level" = "read_committed"
    }}
    format = "text"
    field_delimiter = "\\r"
    schema = {{
      fields {{
        raw_json = "string"
      }}
    }}
    plugin_output = "raw_db"
  }}
}}

transform {{
  Sql {{
    plugin_input = "raw_db"
    plugin_output = "dated_db"
    query = \"\"\"
        SELECT
          REGEXP_SUBSTR(raw_json, '"table" *: *"([^"]+)"', 1, 1, 'c', 1) AS tbl,
          COALESCE(
            REGEXP_SUBSTR(raw_json, '"operate_time" *: *"([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1, 1, 'c', 1),
            REGEXP_SUBSTR(raw_json, '"create_time" *: *"([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1, 1, 'c', 1),
            FROM_UNIXTIME(CAST(REGEXP_SUBSTR(raw_json, '"ts" *: *([0-9]+)', 1, 1, 'c', 1) AS BIGINT), 'yyyy-MM-dd', 'UTC+8')
          ) AS event_dt,
          raw_json
        FROM raw_db
    \"\"\"
  }}
  Sql {{
    plugin_input = "dated_db"
    plugin_output = "routed_db"
    query = \"\"\"
      SELECT tbl, raw_json FROM dated_db
      WHERE tbl IN ({table_in_clause})
        AND event_dt = '${{do_date}}'
    \"\"\"
  }}
}}

sink {{
  # compress_codec = "none" is intentional: SeaTunnel 2.3.11 HdfsFile text sink supports only none/lzo.
  HdfsFile {{
    plugin_input = "routed_db"
    fs.defaultFS = "{hdfs_fs}"
    path = "/origin_data/gmall/db"
    partition_by = ["tbl"]
    partition_dir_expression = "${{v0}}_inc/${{do_date}}"
    is_partition_field_write_in_file = false
    sink_columns = ["tbl", "raw_json"]
    file_format_type = "text"
    row_delimiter = "\\n"
    compress_codec = "none"
    encoding = "UTF-8"
  }}
}}
"""


def write_lf(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(content)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate SeaTunnel 2.3.x job configs")
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="root123456")
    parser.add_argument("--hdfs-fs", default="hdfs://namenode:8020")
    parser.add_argument(
        "--output-dir",
        default=str(Path(__file__).resolve().parent / "jobs"),
        help="Target jobs directory",
    )
    args = parser.parse_args()
    out = Path(args.output_dir)

    for table, cols in IMPORT_TABLES.items():
        write_lf(
            out / "import" / f"gmall.{table}.conf",
            render_import_conf(table, cols, args.mysql_user, args.mysql_password, args.hdfs_fs),
        )

    for table, (schema_cols, pks) in EXPORT_TABLES.items():
        write_lf(
            out / "export" / f"gmall_report.{table}.conf",
            render_export_conf(table, schema_cols, pks, args.mysql_user, args.mysql_password, args.hdfs_fs),
        )

    write_lf(out / "archive" / "kafka_to_hdfs_log.conf", render_archive_log_conf(args.hdfs_fs))
    write_lf(out / "archive" / "kafka_to_hdfs_db.conf", render_archive_db_conf(args.hdfs_fs))

    total = len(IMPORT_TABLES) + len(EXPORT_TABLES) + 2
    print(f"Generated {total} SeaTunnel configs under {out}")


if __name__ == "__main__":
    main()
