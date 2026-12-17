package io.github.zzr20.realtimewarehouse.common.util;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDim;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDwd;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.Properties;


public class FlinkSinkUtil {
    private static <T> void configureKafkaDelivery(KafkaSinkBuilder<T> builder, String txIdPrefix) {
        if (Constant.isKafkaEosEnabled()) {
            builder.setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                    .setTransactionalIdPrefix(Constant.KAFKA_TX_PREFIX + "_" + txIdPrefix)
                    .setProperty(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, String.valueOf(Constant.KAFKA_TX_TIMEOUT_MS));
        } else {
            builder.setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE);
        }
    }

    public static KafkaSink<String> getkafkaSink(String topic) {
        return getkafkaSink(topic, topic);
    }

    public static KafkaSink<String> getkafkaSink(String topic, String txIdPrefix) {
        KafkaSinkBuilder<String> builder = KafkaSink.<String>builder()
                .setBootstrapServers(Constant.KAFKA_BROKERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build());
        configureKafkaDelivery(builder, txIdPrefix);
        return builder.build();
    }

    public static KafkaSink<Tuple2<JSONObject, TableProcessDwd>> getkafkaSink() {
        return getBaseDbKafkaSink("dwd_base_db");
    }

    public static KafkaSink<Tuple2<JSONObject, TableProcessDwd>> getBaseDbKafkaSink(String txIdPrefix) {
        KafkaSinkBuilder<Tuple2<JSONObject, TableProcessDwd>> builder = KafkaSink.<Tuple2<JSONObject, TableProcessDwd>>builder()
                .setBootstrapServers(Constant.KAFKA_BROKERS)
                .setRecordSerializer(new KafkaRecordSerializationSchema<Tuple2<JSONObject, TableProcessDwd>>() {
                                         @Nullable
                                         @Override
                                         public ProducerRecord<byte[], byte[]> serialize(Tuple2<JSONObject, TableProcessDwd> tuple2, KafkaSinkContext context, Long timestamp) {
                                             JSONObject jsonObj = tuple2.f0;
                                             TableProcessDwd tableProcessDwd = tuple2.f1;
                                             String topic = tableProcessDwd.getSinkTable();
                                             return new ProducerRecord<byte[], byte[]>(topic, jsonObj.toJSONString().getBytes());

                                         }
                                     }
                );
        configureKafkaDelivery(builder, txIdPrefix);
        return builder.build();
    }

    //如果数据类型不确定
    public static <T> KafkaSink<T> getkafkaSink(KafkaRecordSerializationSchema<T> kafkaRecordSerializationSchema) {
        return getkafkaSink(kafkaRecordSerializationSchema, "custom_kafka_sink");
    }

    public static <T> KafkaSink<T> getkafkaSink(KafkaRecordSerializationSchema<T> kafkaRecordSerializationSchema, String txIdPrefix) {
        KafkaSinkBuilder<T> builder = KafkaSink.<T>builder()
                .setBootstrapServers(Constant.KAFKA_BROKERS)
                .setRecordSerializer(kafkaRecordSerializationSchema);
        configureKafkaDelivery(builder, txIdPrefix);
        return builder.build();
    }

    //获取DorisSink
    public static DorisSink<String> getDorisSink(String tableName) {
        Properties props = new Properties();
        props.setProperty("format", "json");
        props.setProperty("read_json_by_line", "true"); // 每行一条 json 数据

        DorisExecutionOptions.Builder execBuilder = DorisExecutionOptions.builder()
                .setStreamLoadProp(props)
                .setMaxRetries(3);

        if (Constant.DORIS_ENABLE_2PC) {
            execBuilder
                    .enable2PC()
                    .setLabelPrefix(Constant.DORIS_LABEL_PREFIX + "_" + tableName)
                    .setBufferCount(3)
                    .setBufferSize(1024 * 1024)
                    .setCheckInterval(3000);
        } else {
            execBuilder
                    .disable2PC()
                    .setBatchMode(true)
                    .setBufferFlushMaxRows(10000)
                    .setBufferFlushMaxBytes(10 * 1024 * 1024)
                    .setBufferFlushIntervalMs(5000);
        }

        return DorisSink.<String>builder()
                .setDorisReadOptions(DorisReadOptions.builder().build())
                .setDorisOptions(DorisOptions.builder() // 设置 doris 的连接参数
                        .setFenodes(Constant.DORIS_FE_NODES)
                        .setTableIdentifier(Constant.DORIS_DATABASE + "." + tableName)
                        .setUsername(Constant.DORIS_USERNAME)
                        .setPassword(Constant.DORIS_PASSWORD)
                        .build()
                )
                .setDorisExecutionOptions(execBuilder.build())
                .setSerializer(new SimpleStringSerializer())
                .build();
    }

}
