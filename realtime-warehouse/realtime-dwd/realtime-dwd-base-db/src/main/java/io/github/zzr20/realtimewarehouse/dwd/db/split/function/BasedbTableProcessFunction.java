package io.github.zzr20.realtimewarehouse.dwd.db.split.function;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDwd;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.JdbcUtil;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;


import java.sql.Connection;
import java.util.*;

public class BasedbTableProcessFunction extends BroadcastProcessFunction<JSONObject, TableProcessDwd, Tuple2<JSONObject,TableProcessDwd>> {
    private MapStateDescriptor<String, TableProcessDwd> mapStateDescriptor;

    public BasedbTableProcessFunction(MapStateDescriptor<String, TableProcessDwd> mapStateDescriptor) {
        this.mapStateDescriptor = mapStateDescriptor;
    }

    private Map<String, TableProcessDwd> tableProcessDwdMap=new HashMap<>();
    
    @Override
    public void open(Configuration parameters) throws Exception {
        Connection mysqlConnection = JdbcUtil.getMysqlConnection();
        List<TableProcessDwd> list = JdbcUtil.queryList(mysqlConnection, "select * from " + Constant.MYSQL_CONFIG_DATABASE + ".table_process_dwd", TableProcessDwd.class, true);
        for (TableProcessDwd tableProcessDwd : list) {
            String sourceTable = tableProcessDwd.getSourceTable();
            String sourceType = tableProcessDwd.getSourceType();
            String key = getkey(sourceTable, sourceType);
            tableProcessDwdMap.put(key,tableProcessDwd);

        }
        JdbcUtil.closeMySQLConnection(mysqlConnection);
    }

    private String getkey(String sourceTable, String sourceType) {
        String key = sourceTable +":"+ sourceType;
        return key;
    }

    @Override
    public void processElement(JSONObject jsonObj, BroadcastProcessFunction<JSONObject, TableProcessDwd, Tuple2<JSONObject, TableProcessDwd>>.ReadOnlyContext ctx, Collector<Tuple2<JSONObject, TableProcessDwd>> out) throws Exception {
        String table = jsonObj.getString("table");
        String type = jsonObj.getString("type");
        String key = getkey(table,type);
        ReadOnlyBroadcastState<String, TableProcessDwd> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        TableProcessDwd tp = null;
        if ((tp = broadcastState.get(key)) != null || (tp = tableProcessDwdMap.get(key)) != null){
            JSONObject datajson = jsonObj.getJSONObject("data");
            String sinkColumns = tp.getSinkColumns();
            deleteNotNeedColumns(datajson,sinkColumns);
            Long ts = jsonObj.getLong("ts");
            //事件时间
            datajson.put("ts",ts);
            out.collect(Tuple2.of(datajson,tp));
        }
    }

    @Override
    public void processBroadcastElement(TableProcessDwd tp, BroadcastProcessFunction<JSONObject, TableProcessDwd, Tuple2<JSONObject, TableProcessDwd>>.Context ctx, Collector<Tuple2<JSONObject, TableProcessDwd>> out) throws Exception {
        //获取对配置表进行的操作类型
        String op = tp.getOp();
        //获取广播状态
        BroadcastState<String, TableProcessDwd> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        //获取表名
        String sourceTable = tp.getSourceTable();
        //获取操作类型
        String sourceType = tp.getSourceType();
        //获取key
        String key = getkey(sourceTable,sourceType);
        if("d".equals(op)){
            broadcastState.remove(key);
            tableProcessDwdMap.remove(key);
        }else{
            broadcastState.put(key,tp);
            tableProcessDwdMap.put(key,tp);
        }
    }

    //过滤掉不需要的字段
    private static void deleteNotNeedColumns(JSONObject data, String sinkColumns) {
        List<String> columnlist = Arrays.asList(sinkColumns.split(","));
        Set<Map.Entry<String, Object>> entrySet = data.entrySet();
        entrySet.removeIf(entry -> !columnlist.contains(entry.getKey()));

    }
}
