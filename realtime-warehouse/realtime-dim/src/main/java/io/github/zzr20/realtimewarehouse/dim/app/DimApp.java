package io.github.zzr20.realtimewarehouse.dim.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.dim.function.HBaseSinkFunction;
import io.github.zzr20.realtimewarehouse.dim.function.TableProcessFunction;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDim;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSourceUtil;
import io.github.zzr20.realtimewarehouse.common.util.HBaseUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.BroadcastConnectedStream;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;

import java.util.*;

public class DimApp extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DimApp().start(10001,4,"dim_app",Constant.TOPIC_DB);
    }
    //过滤掉不需要的字段
    private static void deleteNotNeedColumns(JSONObject data, String sinkColumns) {
        List<String> columnlist = Arrays.asList(sinkColumns.split(","));
        Set<Map.Entry<String, Object>> entrySet = data.entrySet();
        entrySet.removeIf(entry -> !columnlist.contains(entry.getKey()));

    }

    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String>kafkaStrDS ) {
        // Initial CDC configuration creates HBase tables and can exceed BaseApp's 6-second timeout.
        env.getCheckpointConfig().setCheckpointTimeout(300000L);
        //对业务流中的数据类型进行转换 jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = etl(kafkaStrDS);
        //使用FlinkCDC读取配置表中的配置信息
        SingleOutputStreamOperator<TableProcessDim> tpDS = readTableProcess(env);
        //根据配置表中的配置信息到Hbase中进行建表或者删除表的操作
        tpDS = createHBaseTable(tpDS);
        //mysqlStrDS.print("配置表原始数据");
        //tpDS.print("配置表对象");
        //将配置流中的配置信息进行广播 --broadcast
        //过滤唯度数据
        SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDim>> dimDS = connect(tpDS, jsonObjDS);

        dimDS.addSink(new HBaseSinkFunction());
    }

    private SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDim>> connect(SingleOutputStreamOperator<TableProcessDim> tpDS, SingleOutputStreamOperator<JSONObject> jsonObjDS) {
        MapStateDescriptor<String, TableProcessDim> mapStateDescriptor = new MapStateDescriptor<String, TableProcessDim>("mapStateDescriptor", String.class, TableProcessDim.class);

        BroadcastStream<TableProcessDim> broadcastDS = tpDS.broadcast(mapStateDescriptor);
        //将主流业务数据和广播流数据进行关联 --connect
        BroadcastConnectedStream<JSONObject, TableProcessDim> connectDS = jsonObjDS.connect(broadcastDS);
        //处理关联后的数据
        SingleOutputStreamOperator<Tuple2<JSONObject,TableProcessDim>> dimDS = connectDS.process(
                new TableProcessFunction(mapStateDescriptor)
        );
        return dimDS;
    }

    private SingleOutputStreamOperator<TableProcessDim> createHBaseTable(SingleOutputStreamOperator<TableProcessDim> tpDS) {
        tpDS = tpDS.map(
                new RichMapFunction<TableProcessDim, TableProcessDim>() {
                    private Connection hbaseConn;
                    @Override
                    public void open(Configuration parameters) throws Exception {
                        hbaseConn = HBaseUtil.getHBaseConnection();
                    }

                    @Override
                    public void close() throws Exception {
                        HBaseUtil.closeHBaseConn(hbaseConn);
                    }

                    @Override
                    public TableProcessDim map(TableProcessDim tableProcessDim) throws Exception {
                        //获取对配置表进行的操作类型
                        String op = tableProcessDim.getOp();
                        //获取hbase中维度表的表名
                        String sinkTable = tableProcessDim.getSinkTable();

                        String[] sinkFamilies = tableProcessDim.getSinkFamily().split(",");
                        if ("d".equals(op)) {
                            HBaseUtil.dropHBaseTable(hbaseConn,Constant.HBASE_NAMESPACE,sinkTable);
                        } else if ("r".equals(op) || "c".equals(op)) {
                            HBaseUtil.createHBaseTable(hbaseConn,Constant.HBASE_NAMESPACE,sinkTable,sinkFamilies);
                        }else {
                            HBaseUtil.dropHBaseTable(hbaseConn,Constant.HBASE_NAMESPACE,sinkTable);
                            HBaseUtil.createHBaseTable(hbaseConn,Constant.HBASE_NAMESPACE,sinkTable,sinkFamilies);
                        }
                        return tableProcessDim;
                    }
                }
        ).setParallelism(1);
        return tpDS;
    }

    private SingleOutputStreamOperator<TableProcessDim> readTableProcess(StreamExecutionEnvironment env) {
        //使用FlinkCDC读取配置表中的配置信息
        //创建Mysql source对象
        MySqlSource<String> mySqlSource = FlinkSourceUtil.getMySqlSource(
                Constant.MYSQL_CONFIG_DATABASE,
                Constant.MYSQL_CONFIG_DATABASE + ".table_process_dim",
                StartupOptions.initial(),
                false,
                Constant.CDC_SERVER_ID_DIM);
        //读取数据，封装为流
        DataStreamSource<String> mysqlStrDS = env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySqlSource")
                .setParallelism(1);
        //配置流的并行度必须为1，否则在配置信息变更时会出现乱序，进而导致一致性问题。比如某条配置信息由A变为B，再由B变为C，
        // 当配置流并行度不为1，且第一次变更和第二次变更日志进入不同分区时，第二次变更可能先到达，下游获取的配置信息会先由A变为C，再由C变为B，与上游不一致。

        //mysqlStrDS.print();
        SingleOutputStreamOperator<TableProcessDim> tpDS = mysqlStrDS.map(
                new MapFunction<String, TableProcessDim>() {
                    @Override
                    public TableProcessDim map(String jsonStr) throws Exception {
                        JSONObject jsonObj = JSON.parseObject(jsonStr);
                        String op = jsonObj.getString("op");
                        TableProcessDim tableProcessDim = new TableProcessDim();
                        if ("d".equals(op)) {
                            tableProcessDim = jsonObj.getObject("before", TableProcessDim.class);
                        }else {
                            tableProcessDim = jsonObj.getObject("after", TableProcessDim.class);
                        }
                        tableProcessDim.setOp(op);
                        return tableProcessDim;
                    }
                }
        ).setParallelism(1);
        //tpDS.print();
        return tpDS;
    }

    private SingleOutputStreamOperator<JSONObject> etl(DataStreamSource<String> kafkaStrDS) {
        SingleOutputStreamOperator<JSONObject> jsonObjDS = kafkaStrDS.process(
                new ProcessFunction<String, JSONObject>() {

                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        JSONObject jsonObj = JSON.parseObject(jsonStr);
                        String db = jsonObj.getString("database");
                        String type = jsonObj.getString("type");
                        String data = jsonObj.getString("data");
                        if (Constant.MYSQL_SOURCE_DATABASE.equals(db)
                                && ("insert".equals(type)
                                || "update".equals(type)
                                || "delete".equals(type)
                                || "bootstrap-insert".equals(type))
                                && data != null
                                && data.length() > 2) {
                            out.collect(jsonObj);
                        }
                    }
                }
        );
        //jsonObjDS.print();
        return jsonObjDS;
    }
}
