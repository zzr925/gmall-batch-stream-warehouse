package io.github.zzr20.realtimewarehouse.dwd.test;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class Test03_Demo {
    public static void main(String[] args) {
        //TODO 基本环境准备
        //指定流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //设置并行度
        env.setParallelism(1);
        //指定表执行环境
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        //TODO 检查点相关设置
        //TODO 从Kafka的first主题中读取员工数据，并创建动态表

        //TODO 从HBase中读取部门数据，并创建动态表
        //TODO 关联员工和部门
        //TODO 将关联结果写到Kafka主题
        //创建动态表和要写入的kafka主题进行映射
        //写入
    }
}
