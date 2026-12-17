package io.github.zzr20.realtimewarehouse.dim.function;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDim;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.HBaseUtil;
import io.github.zzr20.realtimewarehouse.common.util.RedisUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.client.Connection;
import redis.clients.jedis.Jedis;

public class HBaseSinkFunction extends RichSinkFunction<Tuple2<JSONObject, TableProcessDim>> {
    private Connection hbaseConn ;
    private Jedis jedis;
    @Override
    public void open(Configuration parameters) throws Exception {
        hbaseConn = HBaseUtil.getHBaseConnection();
        jedis = RedisUtil.getJedis();
    }

    @Override
    public void close() throws Exception {
        HBaseUtil.closeHBaseConn(hbaseConn);
        RedisUtil.closeJedis(jedis);
    }

    @Override
    public void invoke(Tuple2<JSONObject, TableProcessDim> tup, Context context) throws Exception {
        JSONObject jsonObj = tup.f0;
        TableProcessDim tableProcessDim = tup.f1;
        String type = jsonObj.getString("type");
        jsonObj.remove("type");

        String sinkTable = tableProcessDim.getSinkTable();
        String sinkRowKey = jsonObj.getString(tableProcessDim.getSinkRowKey());

        if ("delete".equals(type)) {
            HBaseUtil.delrow(hbaseConn, Constant.HBASE_NAMESPACE,sinkTable,sinkRowKey);
        }else {
            String sinkFamily = tableProcessDim.getSinkFamily();
            HBaseUtil.putrow(hbaseConn,Constant.HBASE_NAMESPACE,sinkTable,sinkRowKey,sinkFamily,jsonObj);
        }

        //如果维度表发生变化，将redis中缓存的数据清除掉
        if ("update".equals(type) || "delete".equals(type)) {
            String key = RedisUtil.getkey(sinkTable, sinkRowKey);
            jedis.del(key);
        }
    }
}
