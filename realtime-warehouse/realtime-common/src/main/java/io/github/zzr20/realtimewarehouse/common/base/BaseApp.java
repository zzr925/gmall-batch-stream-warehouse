package io.github.zzr20.realtimewarehouse.common.base;

import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSourceUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import static org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION;

public abstract class BaseApp {
    public abstract void handle(StreamExecutionEnvironment env,
                                DataStreamSource<String> stream);

    public void start(int port, int parallelism, String ckAndGroupId, String topic) {
        //指定流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //仅在显式配置覆盖并行度时设置，否则沿用 flink run -p 参数或集群默认并行度
        Integer parallelismOverride = Constant.resolveParallelismOverride();
        if (parallelismOverride != null) {
            env.setParallelism(parallelismOverride);
        }
        //开启检查点
        env.enableCheckpointing(Constant.CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);
        //设置检查点的超时时间
        env.getCheckpointConfig().setCheckpointTimeout(300000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(100);
        //设置job取消后检查点是否保留
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        //设置两个检查点之间最小时间间隔
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000L);
        //设置重启策略
        //env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3,3000L));
        env.setRestartStrategy(RestartStrategies.failureRateRestart(3, Time.days(30), Time.seconds(3)));
        //设置状态后端以及检查点的存储路径
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(Constant.CHECKPOINT_STORAGE + "/" + ckAndGroupId);
        //设置操作hadoop的用户
        if (!Constant.HADOOP_USER_NAME.isEmpty()) {
            System.setProperty("HADOOP_USER_NAME", Constant.HADOOP_USER_NAME);
        }

        //创建消费者对象
        KafkaSource<String> kafkaSource = FlinkSourceUtil.getKafkaSource(ckAndGroupId, topic);
        //消费数据，封装为流
        DataStreamSource<String> kafkanStrDS = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "KafkaSource");

        //执行具体的处理逻辑
        handle(env, kafkanStrDS);

        // 3. 执行 Job
        try {
            env.execute(ckAndGroupId);
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute Flink job: " + ckAndGroupId, e);
        }
    }

}
