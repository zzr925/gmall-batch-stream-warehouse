package io.github.zzr20.realtimewarehouse.ods.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSourceUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Captures MySQL business changes via Flink CDC 3.x and writes Maxwell-compatible JSON events to Kafka topic_db.
 */
public class OdsCdcToKafka {

    private static final DateTimeFormatter DATE_TIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final ZoneId SHANGHAI_ZONE = ZoneId.of("Asia/Shanghai");

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Integer parallelismOverride = Constant.resolveParallelismOverride();
        if (parallelismOverride != null) {
            env.setParallelism(parallelismOverride);
        }

        env.enableCheckpointing(Constant.CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(300000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(100);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000L);
        env.setRestartStrategy(RestartStrategies.failureRateRestart(3, Time.days(30), Time.seconds(3)));
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(Constant.CHECKPOINT_STORAGE + "/ods_cdc_to_kafka");

        if (!Constant.HADOOP_USER_NAME.isEmpty()) {
            System.setProperty("HADOOP_USER_NAME", Constant.HADOOP_USER_NAME);
        }

        StartupOptions startupOptions = resolveStartupOptions();
        String sourceDb = Constant.MYSQL_SOURCE_DATABASE;
        MySqlSource<String> mySqlSource = FlinkSourceUtil.getMySqlSource(
                sourceDb,
                sourceDb + "\\..*",
                startupOptions,
                true,
                Constant.CDC_SERVER_ID_ODS
        );

        DataStreamSource<String> cdcStream = env.fromSource(
                mySqlSource,
                WatermarkStrategy.noWatermarks(),
                "OdsMySqlCdcSource"
        );

        SingleOutputStreamOperator<String> maxwellStream = cdcStream
                .map(OdsCdcToKafka::toMaxwellJson)
                .filter(Objects::nonNull);

        KafkaSink<String> kafkaSink = FlinkSinkUtil.getkafkaSink(new KafkaRecordSerializationSchema<String>() {
            @Override
            public ProducerRecord<byte[], byte[]> serialize(String value, KafkaSinkContext context, Long timestamp) {
                String key = extractKafkaKey(value);
                byte[] keyBytes = key == null ? null : key.getBytes(StandardCharsets.UTF_8);
                return new ProducerRecord<>(Constant.TOPIC_DB, keyBytes, value.getBytes(StandardCharsets.UTF_8));
            }
        }, "ods_cdc_to_kafka");

        maxwellStream.sinkTo(kafkaSink);
        env.execute("OdsCdcToKafka");
    }

    static StartupOptions resolveStartupOptions() {
        String mode = System.getProperty("cdc.startup.mode");
        if (mode == null || mode.trim().isEmpty()) {
            mode = System.getenv("REALTIME_CDC_STARTUP_MODE");
        }
        if (mode != null && "latest".equalsIgnoreCase(mode.trim())) {
            return StartupOptions.latest();
        }
        return StartupOptions.initial();
    }

    /**
     * Converts a Debezium JSON payload (wrapped with schema/payload or unwrapped) emitted by Flink CDC
     * into a Maxwell-compatible JSON message.
     */
    public static String toMaxwellJson(String debeziumJson) {
        if (debeziumJson == null || debeziumJson.trim().isEmpty()) {
            return null;
        }
        JSONObject root = JSON.parseObject(debeziumJson);
        if (root == null) {
            return null;
        }
        JSONObject payload;
        JSONObject schema = null;
        if (root.containsKey("payload") && root.get("payload") instanceof JSONObject) {
            payload = root.getJSONObject("payload");
            schema = root.getJSONObject("schema");
        } else {
            payload = root;
        }
        if (payload == null) {
            return null;
        }
        String op = payload.getString("op");
        String type = mapOperationType(op);
        if (type == null) {
            return null;
        }

        JSONObject source = payload.getJSONObject("source");
        if (source == null) {
            return null;
        }
        String database = source.getString("db");
        String table = source.getString("table");
        if (table == null || table.trim().isEmpty()) {
            return null;
        }

        Map<String, String> logicalTypes = extractFieldLogicalTypes(schema);
        JSONObject before = payload.getJSONObject("before");
        JSONObject after = payload.getJSONObject("after");
        normalizeRow(before, logicalTypes);
        normalizeRow(after, logicalTypes);

        JSONObject data = "d".equals(op) ? before : after;
        if (data == null) {
            return null;
        }

        Long tsMs = payload.getLong("ts_ms");
        if (tsMs == null) {
            tsMs = source.getLong("ts_ms");
        }
        long tsSeconds = (tsMs != null ? tsMs : System.currentTimeMillis()) / 1000L;

        JSONObject result = new JSONObject();
        result.put("database", database);
        result.put("table", table);
        result.put("type", type);
        result.put("ts", tsSeconds);
        result.put("data", data);

        if ("u".equals(op) && before != null && after != null) {
            JSONObject old = new JSONObject();
            for (Map.Entry<String, Object> entry : before.entrySet()) {
                String column = entry.getKey();
                Object oldValue = entry.getValue();
                Object newValue = after.get(column);
                if (!Objects.equals(oldValue, newValue)) {
                    old.put(column, oldValue);
                }
            }
            if (!old.isEmpty()) {
                result.put("old", old);
            }
        }
        return result.toJSONString();
    }

    static Map<String, String> extractFieldLogicalTypes(JSONObject schema) {
        Map<String, String> logicalTypes = new HashMap<>();
        if (schema == null) {
            return logicalTypes;
        }
        JSONArray topFields = schema.getJSONArray("fields");
        if (topFields == null) {
            return logicalTypes;
        }
        for (int i = 0; i < topFields.size(); i++) {
            JSONObject topField = topFields.getJSONObject(i);
            if (topField == null) {
                continue;
            }
            String fieldName = topField.getString("field");
            if (!"after".equals(fieldName) && !"before".equals(fieldName)) {
                continue;
            }
            JSONArray rowFields = topField.getJSONArray("fields");
            if (rowFields == null) {
                continue;
            }
            for (int j = 0; j < rowFields.size(); j++) {
                JSONObject colField = rowFields.getJSONObject(j);
                if (colField == null) {
                    continue;
                }
                String colName = colField.getString("field");
                String logicalName = colField.getString("name");
                if (colName != null && logicalName != null && !logicalName.trim().isEmpty()) {
                    logicalTypes.put(colName, logicalName);
                }
            }
        }
        return logicalTypes;
    }

    static void normalizeRow(JSONObject row, Map<String, String> logicalTypes) {
        if (row == null || logicalTypes == null || logicalTypes.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            Object val = entry.getValue();
            if (val == null) {
                continue;
            }
            String logicalType = logicalTypes.get(entry.getKey());
            if (logicalType == null) {
                continue;
            }
            Object normalized = normalizeTemporalValue(val, logicalType);
            if (normalized != val) {
                entry.setValue(normalized);
            }
        }
    }

    private static Object normalizeTemporalValue(Object val, String logicalType) {
        if ("io.debezium.time.Date".equals(logicalType) && val instanceof Number) {
            return LocalDate.ofEpochDay(((Number) val).longValue()).toString();
        }
        if ("io.debezium.time.Timestamp".equals(logicalType) && val instanceof Number) {
            return Instant.ofEpochMilli(((Number) val).longValue())
                    .atOffset(ZoneOffset.UTC)
                    .format(DATE_TIME_FMT);
        }
        if ("io.debezium.time.MicroTimestamp".equals(logicalType) && val instanceof Number) {
            return Instant.ofEpochMilli(Math.floorDiv(((Number) val).longValue(), 1000L))
                    .atOffset(ZoneOffset.UTC)
                    .format(DATE_TIME_FMT);
        }
        if ("io.debezium.time.NanoTimestamp".equals(logicalType) && val instanceof Number) {
            return Instant.ofEpochMilli(Math.floorDiv(((Number) val).longValue(), 1_000_000L))
                    .atOffset(ZoneOffset.UTC)
                    .format(DATE_TIME_FMT);
        }
        if ("io.debezium.time.ZonedTimestamp".equals(logicalType) && val instanceof String) {
            try {
                return OffsetDateTime.parse((String) val)
                        .atZoneSameInstant(SHANGHAI_ZONE)
                        .format(DATE_TIME_FMT);
            } catch (DateTimeParseException ignored) {
                return val;
            }
        }
        return val;
    }

    private static String mapOperationType(String op) {
        if ("r".equals(op)) {
            return "bootstrap-insert";
        }
        if ("c".equals(op)) {
            return "insert";
        }
        if ("u".equals(op)) {
            return "update";
        }
        if ("d".equals(op)) {
            return "delete";
        }
        return null;
    }

    static String extractKafkaKey(String maxwellJson) {
        if (maxwellJson == null || maxwellJson.trim().isEmpty()) {
            return null;
        }
        JSONObject obj = JSON.parseObject(maxwellJson);
        if (obj == null) {
            return null;
        }
        String table = obj.getString("table");
        JSONObject data = obj.getJSONObject("data");
        String pk = "";
        if (data != null) {
            if (data.get("id") != null) {
                pk = String.valueOf(data.get("id"));
            } else if (data.get("dic_code") != null) {
                pk = String.valueOf(data.get("dic_code"));
            }
        }
        return (table == null ? "" : table) + ":" + pk;
    }
}
