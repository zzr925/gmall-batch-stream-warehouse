package io.github.zzr20.realtimewarehouse.common.function;

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.HBaseUtil;
import io.github.zzr20.realtimewarehouse.common.util.RedisUtil;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.hadoop.hbase.client.Connection;
import redis.clients.jedis.Jedis;

public abstract class DimMapFunction<T> extends RichMapFunction<T,T> implements DimJoinFunction<T> {
    private Connection hbaseConn;

    private Jedis jedis;

    @Override
    public void open(Configuration parameters) throws Exception  {
        hbaseConn = HBaseUtil.getHBaseConnection();
        jedis = RedisUtil.getJedis();
    }

    @Override
    public void close() throws Exception {
        HBaseUtil.closeHBaseConn(hbaseConn);
        RedisUtil.closeJedis(jedis);
    }

    @Override
    public T map(T obj) throws Exception {
        //根据流中的对象获取要关联的维度得主健
        String key = getRowkey(obj);
        //根据维度主键先到redis中查询主键
        JSONObject dimjsonObj = RedisUtil.readDim(jedis, getTableName(), key);

        if(dimjsonObj!=null){
            //如果在redis中找到相对应的维度数据，则返回
            System.out.println("---从redis中找到了"+getTableName()+"表的"+key+"的数据---");
        }else{
            //如果没找到，到HBase中查询，在将结果放到redis缓存起来
            dimjsonObj = HBaseUtil.getRow(hbaseConn, Constant.HBASE_NAMESPACE,getTableName(),key,JSONObject.class);
            if(dimjsonObj!=null){
                System.out.println("---从HBase中找到了"+getTableName()+"表的"+key+"的数据---");
                RedisUtil.writeDim(jedis, getTableName(), key, dimjsonObj);
            }else {
                System.out.println("---没有找到"+getTableName()+"表的"+key+"的数据---");
            }
        }

        //将维度对象相关维度属性补充到流中对象上
        if (dimjsonObj != null) {
            addDims(obj,dimjsonObj);
        }
        return obj;
    }


}
