package io.github.zzr20.realtimewarehouse.common.util;

import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceBuilder;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

public class FlinkSourceUtil {
    public static KafkaSource<String> getKafkaSource(String groupId, String topic) {
        KafkaSourceBuilder<String> kafkaSourceBuilder = KafkaSource.<String>builder()
                .setBootstrapServers(Constant.KAFKA_BROKERS)
                .setGroupId(getKafkaGroupId(groupId))
                .setTopics(topic)
                // 从配置的起始位点开始消费
                .setStartingOffsets(getKafkaStartingOffsets())
                //如果使用Flink提供的SimpleStringSchema对String类型做反序列化操作，如果消息为空，会报错
                .setValueOnlyDeserializer(
                        new DeserializationSchema<String>() {
                            @Override
                            public String deserialize(byte[] message) throws IOException {
                                if (message != null) {
                                    return new String(message, StandardCharsets.UTF_8);
                                }
                                return null;
                            }

                            @Override
                            public boolean isEndOfStream(String nextElement) {
                                return false;
                            }

                            @Override
                            public TypeInformation<String> getProducedType() {
                                return TypeInformation.of(String.class);
                            }
                        }
                );
        if (Constant.isKafkaEosEnabled()) {
            kafkaSourceBuilder.setProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }
        if (Boolean.getBoolean("kafka.bounded")) {
            kafkaSourceBuilder.setBounded(OffsetsInitializer.latest());
        }
        return kafkaSourceBuilder.build();
    }

    private static OffsetsInitializer getKafkaStartingOffsets() {
        String startupMode = Constant.resolveKafkaStartupMode();
        if ("earliest".equalsIgnoreCase(startupMode)) {
            return OffsetsInitializer.earliest();
        }
        if ("group-offsets".equalsIgnoreCase(startupMode)) {
            return OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST);
        }
        if ("timestamp".equalsIgnoreCase(startupMode)) {
            String timestamp = Constant.resolveKafkaStartupTimestamp();
            if (timestamp == null || timestamp.trim().isEmpty()) {
                throw new IllegalArgumentException("kafka.startup.timestamp is required when kafka.startup.mode=timestamp");
            }
            return OffsetsInitializer.timestamp(Long.parseLong(timestamp.trim()));
        }
        return OffsetsInitializer.latest();
    }

    private static String getKafkaGroupId(String groupId) {
        String overrideGroupId = System.getProperty("kafka.group.id");
        if (overrideGroupId == null || overrideGroupId.trim().isEmpty()) {
            return groupId;
        }
        return overrideGroupId.trim();
    }

    public static MySqlSource<String> getMySqlSource(String database, String tableName) {
        return getMySqlSource(database, database + "." + tableName, StartupOptions.initial(), false, null);
    }

    public static MySqlSource<String> getMySqlSource(String database, String tableList, StartupOptions startupOptions) {
        return getMySqlSource(database, tableList, startupOptions, false, null);
    }

    public static MySqlSource<String> getMySqlSource(
            String database,
            String tableList,
            StartupOptions startupOptions,
            boolean includeSchema) {
        return getMySqlSource(database, tableList, startupOptions, includeSchema, null);
    }

    public static MySqlSource<String> getMySqlSource(
            String database,
            String tableList,
            StartupOptions startupOptions,
            boolean includeSchema,
            String serverId) {
        Properties props = new Properties();
        props.setProperty("useSSL", "false");
        props.setProperty("allowPublicKeyRetrieval", "true");

        Properties debeziumProps = new Properties();
        debeziumProps.setProperty("decimal.handling.mode", "string");
        debeziumProps.setProperty("bigint.unsigned.handling.mode", "long");

        MySqlSourceBuilder<String> builder = MySqlSource.<String>builder()
                .hostname(Constant.MYSQL_HOST)
                .port(Constant.MYSQL_PORT)
                .databaseList(database)
                .tableList(tableList)
                .deserializer(new JsonDebeziumDeserializationSchema(includeSchema))
                .username(Constant.MYSQL_USER_NAME)
                .password(Constant.MYSQL_PASSWORD)
                .serverTimeZone("Asia/Shanghai")
                .startupOptions(startupOptions)
                .jdbcProperties(props)
                .debeziumProperties(debeziumProps);
        if (serverId != null && !serverId.trim().isEmpty()) {
            builder.serverId(serverId.trim());
        }
        return builder.build();
    }
}
