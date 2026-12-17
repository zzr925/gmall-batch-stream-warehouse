package io.github.zzr20.realtimewarehouse.common.util;

import io.github.zzr20.realtimewarehouse.common.constant.Constant;

public class SQLutil {
    public static String getkafkaDDL(String topic,String groupid){
        String isolationOption = Constant.isKafkaEosEnabled()
                ? "  'properties.isolation.level' = 'read_committed',\n"
                : "";
        return "WITH (\n" +
                "'connector' = 'kafka',\n" +
                "  'topic' = '"+topic+"',\n" +
                "  'properties.bootstrap.servers' = '" + Constant.KAFKA_BROKERS + "',\n" +
                "  'properties.group.id' = '"+groupid+"',\n" +
                isolationOption +
                getKafkaStartupOptions() +
                "  'format' = 'json'\n" +
                ")";
    }

    private static String getKafkaStartupOptions() {
        String startupMode = Constant.resolveKafkaStartupMode();
        if ("earliest".equalsIgnoreCase(startupMode)) {
            return "  'scan.startup.mode' = 'earliest-offset',\n";
        }
        if ("group-offsets".equalsIgnoreCase(startupMode)) {
            return "  'scan.startup.mode' = 'group-offsets',\n";
        }
        if ("timestamp".equalsIgnoreCase(startupMode)) {
            String timestamp = Constant.resolveKafkaStartupTimestamp();
            if (timestamp == null || timestamp.trim().isEmpty()) {
                throw new IllegalArgumentException("kafka.startup.timestamp is required when kafka.startup.mode=timestamp");
            }
            return "  'scan.startup.mode' = 'timestamp',\n" +
                    "  'scan.startup.timestamp-millis' = '" + timestamp.trim() + "',\n";
        }
        return "  'scan.startup.mode' = 'latest-offset',\n";
    }

    public static String getHBaseDDL(String tablename){
        return "WITH (\n" +
                " 'connector' = 'hbase-2.2',\n" +
                        " 'table-name' = '"+Constant.HBASE_NAMESPACE+":"+ tablename + "',\n" +
                        " 'zookeeper.quorum' = '" + Constant.HBASE_ZOOKEEPER_QUORUM + "',\n" +
                        " 'lookup.async' = 'true',\n" +
                        " 'lookup.cache' = 'PARTIAL',\n" +
                        " 'lookup.partial-cache.max-rows' = '500',\n" +
                        " 'lookup.partial-cache.expire-after-write' = '1 hour',\n" +
                        " 'lookup.partial-cache.expire-after-access'= '1 hour'\n" +
                        ")";
    }

    /**
     * Upsert Kafka sink DDL. Note: Flink 1.19 UpsertKafkaDynamicTableFactory does not expose
     * sink.delivery-guarantee; it writes keyed upserts with at-least-once semantics and relies
     * on downstream primary-key deduplication.
     */
    public static String getUpsatekafkaDDL(String topic){
        return "WITH (\n" +
                "  'connector' = 'upsert-kafka',\n" +
                        "  'topic' = '"+topic+"',\n" +
                        "  'properties.bootstrap.servers' = '"+Constant.KAFKA_BROKERS+"',\n" +
                        "  'key.format' = 'json',\n" +
                        "  'value.format' = 'json'\n" +
                        ")";
    }
}
