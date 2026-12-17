package io.github.zzr20.realtimewarehouse.dim.function;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDim;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.JdbcUtil;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.sql.*;
import java.util.*;

public class TableProcessFunction extends BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>{
    private Map<String,TableProcessDim> configMap = new HashMap<>();
    private MapStateDescriptor<String, TableProcessDim> mapStateDescriptor;

    public TableProcessFunction(MapStateDescriptor<String, TableProcessDim> mapStateDescriptor) {
        this.mapStateDescriptor = mapStateDescriptor;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        //将配置表中的配置信息预加载到程序configMap中
        //注册驱动
        Connection mysqlConnection = JdbcUtil.getMysqlConnection();
        List<TableProcessDim> tableProcessDimList = JdbcUtil.queryList(mysqlConnection, "select * from " + Constant.MYSQL_CONFIG_DATABASE + ".table_process_dim", TableProcessDim.class, true);
        for (TableProcessDim tableProcessDim : tableProcessDimList) {
            configMap.put(tableProcessDim.getSourceTable(),tableProcessDim);
        }
        JdbcUtil.closeMySQLConnection(mysqlConnection);

    }

    //处理主流业务数据      根据维度表名到广播状态中读取配置信息，判断是否为维度
    @Override
    public void processElement(JSONObject jsonObj, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>.ReadOnlyContext ctx, Collector<Tuple2<JSONObject,TableProcessDim>> out) throws Exception {
        String table = jsonObj.getString("table");
        ReadOnlyBroadcastState<String, TableProcessDim> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        //根据维度表名到广播状态中获取对应的配置信息，如果没有，在尝试到configMap中获取
        TableProcessDim tableProcessDim = null;
        if ((tableProcessDim = broadcastState.get(table)) != null || (tableProcessDim = configMap.get(table)) != null) {
            //如果根据表名获取到了对应的配置信息，说明当前处理的是维度数据

            //将维度数据继续向下游传递（只需传递data属性内容即可
            JSONObject data = jsonObj.getJSONObject("data");
            //
            String sinkColumns = tableProcessDim.getSinkColumns();
            deleteNotNeedColumns(data,sinkColumns);
            //在向下游传递数据前，补充对维度数据的操作类型属性
            String type = jsonObj.getString("type");
            data.put("type", type);
            out.collect(Tuple2.of(data, tableProcessDim));

        }


    }

    //处理广播流配置信息    将配置信息放到广播状态中 k:维度表名 V:一个配置对象
    @Override
    public void processBroadcastElement(TableProcessDim tp, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>.Context ctx, Collector<Tuple2<JSONObject,TableProcessDim>> out) throws Exception {
        //获取对配置表进行的操作的类型
        String op = tp.getOp();
        //获取广播状态
        BroadcastState<String, TableProcessDim> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        //获取维度表名称
        String sourceTable = tp.getSourceTable();

        if ("d".equals(op)) {
            //从配置表中删除一条数据，将对应的配置信息从广播流中删除
            broadcastState.remove(sourceTable);
            configMap.remove(sourceTable);
        } else  {
            //对配置表中读取、修改或者增加操作，将最新的配置信息放到广播流中
            broadcastState.put(sourceTable, tp);
            configMap.put(sourceTable, tp);
        }
    }
    //过滤掉不需要的字段
    private static void deleteNotNeedColumns(JSONObject data, String sinkColumns) {
        List<String> columnlist = Arrays.asList(sinkColumns.split(","));
        Set<Map.Entry<String, Object>> entrySet = data.entrySet();
        entrySet.removeIf(entry -> !columnlist.contains(entry.getKey()));

    }
}

