package io.github.zzr20.realtimewarehouse.common.constant;

public class Constant {
    public static final String KAFKA_BROKERS = getConfig("realtime.kafka.brokers", "REALTIME_KAFKA_BROKERS", "localhost:9092");

    public static final String TOPIC_DB = "topic_db";
    public static final String TOPIC_LOG = "topic_log";

    public static final String MYSQL_HOST = getConfig("realtime.mysql.host", "REALTIME_MYSQL_HOST", "localhost");
    public static final int MYSQL_PORT = Integer.parseInt(getConfig("realtime.mysql.port", "REALTIME_MYSQL_PORT", "3306"));
    public static final String MYSQL_USER_NAME = getConfig("realtime.mysql.username", "REALTIME_MYSQL_USERNAME", "root");
    public static final String MYSQL_PASSWORD = getConfig("realtime.mysql.password", "REALTIME_MYSQL_PASSWORD", "");
    public static final String HBASE_NAMESPACE = getConfig("realtime.hbase.namespace", "REALTIME_HBASE_NAMESPACE", "realtime_warehouse");
    public static final String HBASE_ZOOKEEPER_QUORUM = getConfig("realtime.hbase.zookeeper.quorum", "REALTIME_HBASE_ZOOKEEPER_QUORUM", "localhost");
    public static final String HBASE_ZOOKEEPER_PORT = getConfig("realtime.hbase.zookeeper.port", "REALTIME_HBASE_ZOOKEEPER_PORT", "2181");
    public static final String REDIS_HOST = getConfig("realtime.redis.host", "REALTIME_REDIS_HOST", "localhost");
    public static final int REDIS_PORT = Integer.parseInt(getConfig("realtime.redis.port", "REALTIME_REDIS_PORT", "6379"));
    public static final int REDIS_DATABASE = Integer.parseInt(getConfig("realtime.redis.database", "REALTIME_REDIS_DATABASE", "2"));

    public static final String MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver";
    public static final String MYSQL_URL = "jdbc:mysql://" + MYSQL_HOST + ":" + MYSQL_PORT
            + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8";
    public static final String MYSQL_SOURCE_DATABASE = getConfig("realtime.mysql.database", "REALTIME_MYSQL_DATABASE", "gmall");
    public static final String MYSQL_CONFIG_DATABASE = getConfig("realtime.mysql.config-database", "REALTIME_MYSQL_CONFIG_DATABASE", "gmall_config");

    public static final String TOPIC_DWD_TRAFFIC_START = "dwd_traffic_start";
    public static final String TOPIC_DWD_TRAFFIC_ERR = "dwd_traffic_err";
    public static final String TOPIC_DWD_TRAFFIC_PAGE = "dwd_traffic_page";
    public static final String TOPIC_DWD_TRAFFIC_ACTION = "dwd_traffic_action";
    public static final String TOPIC_DWD_TRAFFIC_DISPLAY = "dwd_traffic_display";

    public static final String TOPIC_DWD_INTERACTION_COMMENT_INFO = "dwd_interaction_comment_info";
    public static final String TOPIC_DWD_TRADE_CART_ADD = "dwd_trade_cart_add";

    public static final String TOPIC_DWD_TRADE_ORDER_DETAIL = "dwd_trade_order_detail";

    public static final String TOPIC_DWD_TRADE_ORDER_CANCEL = "dwd_trade_order_cancel";

    public static final String TOPIC_DWD_TRADE_ORDER_PAYMENT_SUCCESS = "dwd_trade_order_payment_success";
    public static final String TOPIC_DWD_TRADE_ORDER_REFUND = "dwd_trade_order_refund";

    public static final String TOPIC_DWD_TRADE_REFUND_PAYMENT_SUCCESS = "dwd_trade_refund_payment_success";

    public static final String TOPIC_DWD_USER_REGISTER = "dwd_user_register";

    public static final String DORIS_FE_NODES = getConfig("realtime.doris.fe-nodes", "REALTIME_DORIS_FE_NODES", "localhost:8030");
    public static final String DORIS_USERNAME = getConfig("realtime.doris.username", "REALTIME_DORIS_USERNAME", "root");
    public static final String DORIS_PASSWORD = getConfig("realtime.doris.password", "REALTIME_DORIS_PASSWORD", "");
    public static final String CHECKPOINT_STORAGE = getConfig("realtime.checkpoint.storage", "REALTIME_CHECKPOINT_STORAGE", "file:///tmp/realtime-warehouse/checkpoints");
    public static final String HADOOP_USER_NAME = getConfig("realtime.hadoop.user", "HADOOP_USER_NAME", "");

    public static final String DORIS_DATABASE = getConfig("realtime.doris.database", "REALTIME_DORIS_DATABASE", "realtime_warehouse");
    public static final boolean DORIS_ENABLE_2PC = Boolean.parseBoolean(getConfig("realtime.doris.enable-2pc", "REALTIME_DORIS_ENABLE_2PC", "true"));
    public static final String DORIS_LABEL_PREFIX = getConfig("realtime.doris.label-prefix", "REALTIME_DORIS_LABEL_PREFIX", "realtime");
    public static final long CHECKPOINT_INTERVAL_MS = Long.parseLong(getConfig("realtime.checkpoint.interval-ms", "REALTIME_CHECKPOINT_INTERVAL_MS", "15000"));
    public static final boolean REDIS_CACHE_ENABLED = Boolean.parseBoolean(getConfig("realtime.redis.cache-enabled", "REALTIME_REDIS_CACHE_ENABLED", "true"));

    public static final boolean KAFKA_ENABLE_EOS = Boolean.parseBoolean(getConfig("realtime.kafka.enable-eos", "REALTIME_KAFKA_ENABLE_EOS", "true"));
    public static final String KAFKA_TX_PREFIX = getConfig("realtime.kafka.tx-prefix", "REALTIME_KAFKA_TX_PREFIX", DORIS_LABEL_PREFIX);
    public static final long KAFKA_TX_TIMEOUT_MS = Long.parseLong(getConfig("realtime.kafka.tx-timeout-ms", "REALTIME_KAFKA_TX_TIMEOUT_MS", "600000"));
    public static final String CDC_SERVER_ID_ODS = getConfig("realtime.cdc.server-id.ods", "REALTIME_CDC_SERVER_ID_ODS", "5401-5410");
    public static final String CDC_SERVER_ID_DIM = getConfig("realtime.cdc.server-id.dim", "REALTIME_CDC_SERVER_ID_DIM", "5421-5430");
    public static final String CDC_SERVER_ID_DWD = getConfig("realtime.cdc.server-id.dwd", "REALTIME_CDC_SERVER_ID_DWD", "5441-5450");

    public static int dwsOutOfOrderSeconds() {
        int seconds = Integer.parseInt(getConfig("dws.out-of-order.seconds", "DWS_OUT_OF_ORDER_SECONDS", "5"));
        if (seconds < 0 || seconds > 86400) {
            throw new IllegalArgumentException("DWS out-of-order bound must be between 0 and 86400 seconds");
        }
        return seconds;
    }

    public static Integer resolveParallelismOverride() {
        String raw = getConfig("flink.parallelism", "REALTIME_FLINK_PARALLELISM", "");
        if (raw.isEmpty()) {
            return null;
        }
        int parsed = Integer.parseInt(raw);
        return parsed > 0 ? parsed : null;
    }

    public static String resolveKafkaStartupMode() {
        return getConfig("kafka.startup.mode", "REALTIME_KAFKA_STARTUP_MODE", "latest");
    }

    public static String resolveKafkaStartupTimestamp() {
        return getConfig("kafka.startup.timestamp", "REALTIME_KAFKA_STARTUP_TIMESTAMP", "");
    }

    public static boolean isKafkaEosEnabled() {
        return Boolean.parseBoolean(getConfig("realtime.kafka.enable-eos", "REALTIME_KAFKA_ENABLE_EOS", "true"));
    }

    private static String getConfig(String propertyName, String environmentName, String defaultValue) {
        String value = System.getProperty(propertyName);
        if (value == null || value.trim().isEmpty()) {
            value = System.getenv(environmentName);
        }
        return value == null || value.trim().isEmpty() ? defaultValue : value.trim();
    }

}
