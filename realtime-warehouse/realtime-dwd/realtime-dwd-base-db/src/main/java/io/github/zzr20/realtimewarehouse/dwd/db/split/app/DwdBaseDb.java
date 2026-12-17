package io.github.zzr20.realtimewarehouse.dwd.db.split.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDwd;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSourceUtil;
import io.github.zzr20.realtimewarehouse.dwd.db.split.function.BasedbTableProcessFunction;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.BroadcastConnectedStream;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

public class DwdBaseDb extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwdBaseDb().start(10019, 4, "dwd_base_db",Constant.TOPIC_DB);
    }

    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 对流中的数据进行类型转换并进行简单的ETL jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        try {
                            JSONObject jsonObj = JSON.parseObject(jsonStr);
                            String type = jsonObj.getString("type");
                            if (!type.startsWith("bootstrap-")) {
                                out.collect(jsonObj);
                            }
                        } catch (Exception e) {
                            throw new RuntimeException("这不是一个标准的json");
                        }

                    }
                }
        );
        //jsonObjDS.print();
        //TODO 使用FlinkCDC读取配置表中的配置信息
        //创建Mysqlsource对象
        MySqlSource<String> mySqlSource = FlinkSourceUtil.getMySqlSource(
                Constant.MYSQL_CONFIG_DATABASE,
                Constant.MYSQL_CONFIG_DATABASE + ".table_process_dwd",
                StartupOptions.initial(),
                false,
                Constant.CDC_SERVER_ID_DWD);
        //读取数据，封装为流（配置流并行度必须为1以保持变更顺序并避免多余MySQL连接）
        DataStreamSource<String> mysqlstrDS = env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "mysql_source")
                .setParallelism(1);
        //对流中的数据进行类型转换 jsonStr -> 实体类对象
        SingleOutputStreamOperator<TableProcessDwd> tpDS = mysqlstrDS.map(
                new MapFunction<String, TableProcessDwd>() {
                    @Override
                    public TableProcessDwd map(String jsonStr) throws Exception {
                        JSONObject jsonObj = JSON.parseObject(jsonStr);
                        String op = jsonObj.getString("op");
                        TableProcessDwd tp = null;
                        if ("d".equals(op)) {
                            tp = jsonObj.getObject("before", TableProcessDwd.class);
                        }else {
                            tp = jsonObj.getObject("after", TableProcessDwd.class);
                        }
                        tp.setOp(op);
                        return tp;
                    }
                }
        ).setParallelism(1);
        //tpDS.print();
        //TODO 对配置流进行广播 --broadcast
        MapStateDescriptor<String, TableProcessDwd> mapStateDescriptor = new MapStateDescriptor<>("table_process_dwd", String.class, TableProcessDwd.class);
        BroadcastStream<TableProcessDwd> broadcastDS = tpDS.broadcast(mapStateDescriptor);
        //TODO 关联主流业务数据和广播流中的配置数据 --connect
        BroadcastConnectedStream<JSONObject, TableProcessDwd> connectDS = jsonObjDS.connect(broadcastDS);
        //TODO 对关联后的数据进行处理 --process
        SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDwd>> splitDs = connectDS.process(new BasedbTableProcessFunction(mapStateDescriptor));
        //TODO 将处理逻辑比较简单的事实表数据写到kafka不同主题中
        splitDs.sinkTo(FlinkSinkUtil.getBaseDbKafkaSink("dwd_base_db"));
    }
}
