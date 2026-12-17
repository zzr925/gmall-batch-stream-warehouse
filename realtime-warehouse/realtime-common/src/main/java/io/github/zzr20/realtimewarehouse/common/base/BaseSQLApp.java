package io.github.zzr20.realtimewarehouse.common.base;

import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.SQLutil;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public abstract  class BaseSQLApp {
    public void start(int port, int parallelism, String ck){
        //TODO 基本环境准备
        //指定流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //仅在显式配置覆盖并行度时设置，否则沿用 flink run -p 参数或集群默认并行度
        Integer parallelismOverride = Constant.resolveParallelismOverride();
        if (parallelismOverride != null) {
            env.setParallelism(parallelismOverride);
        }
        //指定表执行环境
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        tableEnv.getConfig().setLocalTimeZone(DateFormatUtil.SHANGHAI_ZONE);
        tableEnv.getConfig().set("table.exec.source.idle-timeout", "15 s");
        tableEnv.getConfig().set("pipeline.name", ck);
        //TODO 检查点相关设置
        //开启检查点
        env.enableCheckpointing(Constant.CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);
        //设置检查点超时时间
        env.getCheckpointConfig().setCheckpointTimeout(300000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(100);
        //设置状态消失后，检查点是否保留
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        //设置两个检查点之间的最小时间间隔
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000L);
        //设置重启策略
        env.setRestartStrategy(RestartStrategies.failureRateRestart(3, Time.days(30),Time.seconds(3)));
        //设置状态后端
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(Constant.CHECKPOINT_STORAGE + "/" + ck);
        //设置操作的hadoop的用户
        if (!Constant.HADOOP_USER_NAME.isEmpty()) {
            System.setProperty("HADOOP_USER_NAME", Constant.HADOOP_USER_NAME);
        }
        //TODO 业务处理逻辑
        handle(tableEnv);
    }

    public abstract  void handle(StreamTableEnvironment tableEnv) ;

    //TODO 从kafka的topic_db主题中读取数据，创建动态表  --kafka连接器
    public void readOdsdb(StreamTableEnvironment tableEnv,String groupId) {
        tableEnv.executeSql("CREATE TABLE topic_db (\n" +
                "       `database` string,\n" +
                "       `table` string,\n" +
                "       `type` string,\n" +
                "       `ts` bigint,\n" +
                "       `data` MAP<string,string>,\n" +
                "       `old` MAP<string,string>,\n" +
                "       proc_time as proctime(),\n" +
                "et as to_timestamp_ltz(ts, 0), " +
                "watermark for et as et - interval '3' second " +
                ")" + SQLutil.getkafkaDDL(Constant.TOPIC_DB,groupId));
    }
    public void readBasedic(StreamTableEnvironment tableEnv) {
        //TODO 从hbase中读取字典数据，创建动态表 --hbase连接器
        tableEnv.executeSql("CREATE TABLE base_dic (\n" +
                " dic_code string,\n" +
                " info ROW<dic_name string>,\n" +
                " PRIMARY KEY (dic_code) NOT ENFORCED\n" +
                ") " + SQLutil.getHBaseDDL("dim_base_dic"));
        //tableEnv.executeSql("select * from base_dic").print();
    }
}
