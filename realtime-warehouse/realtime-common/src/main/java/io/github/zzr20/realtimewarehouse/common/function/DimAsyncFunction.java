package io.github.zzr20.realtimewarehouse.common.function;
//发送异步进行维度关联的模板

import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.HBaseUtil;
import io.github.zzr20.realtimewarehouse.common.util.RedisUtil;
import io.lettuce.core.api.StatefulRedisConnection;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.hadoop.hbase.client.AsyncConnection;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Slf4j
public abstract class DimAsyncFunction<T> extends RichAsyncFunction<T,T> implements DimJoinFunction<T>{
    private AsyncConnection hbaseAsyncConnection;

    private StatefulRedisConnection<String, String> redisAsyncConnection;

    public void open(Configuration parameters) throws Exception {
        hbaseAsyncConnection = HBaseUtil.getHBaseAsyncConnection();
        redisAsyncConnection = RedisUtil.getRedisAsyncConnection();
    }

    public void close() throws Exception {
        HBaseUtil.closeHBaseAsyncConnection(hbaseAsyncConnection);
        RedisUtil.closeRedisConnection(redisAsyncConnection);
    }

    @Override
    public void asyncInvoke(T input, ResultFuture<T> resultFuture) throws Exception {
        String key = getRowkey(input);
        if (StringUtils.isEmpty(key)) {
            resultFuture.complete(Collections.singleton(input));
            return;
        }
        //创建异步编排对象,有入参，有返回值
        CompletableFuture.supplyAsync(
                new Supplier<JSONObject>() {
                    @Override
                    public JSONObject get() {
                        //根据维度的主键在Redis中获取维度数据
                        return RedisUtil.readDimAsync(redisAsyncConnection, getTableName(), key);
                    }
                }
        ).thenApplyAsync(
                new Function<JSONObject, JSONObject>() {
                    @Override
                    public JSONObject apply(JSONObject jsonObject) {
                        if (jsonObject != null) {
                            //如果在Redis中找到了要关联的维度(缓存命中)，直接将命中的维度作为结果返回
                            log.debug("Redis cache hit: table={}, key={}", getTableName(), key);
                        } else {
                            //如果在Redis中没有找到要关联的维度，发送请求到HBase中查找
                            try {
                                jsonObject = HBaseUtil.readDimAsync(hbaseAsyncConnection, Constant.HBASE_NAMESPACE, getTableName(), key);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                            //将查找到的维度数据放到Redis中缓存起来，方便下次查询使用
                            if (jsonObject != null) {
                                log.debug("HBase fallback hit: table={}, key={}", getTableName(), key);
                                RedisUtil.writeDimAsync(redisAsyncConnection, getTableName(), key, jsonObject);
                            } else {
                                log.debug("Dim row not found: table={}, key={}", getTableName(), key);
                            }
                        }
                        return jsonObject;
                    }
                }
        ).thenAcceptAsync(
                new Consumer<JSONObject>() {
                    @Override
                    public void accept(JSONObject jsonObject) {
                        if (jsonObject != null) {
                            //将维度对象相关维度属性补充到流中对象上
                            addDims(input, jsonObject);
                        }
                        //获取数据库交互的结果并发送给ResultFuture的回调函数，将关联后的数据传递到下游
                        resultFuture.complete(Collections.singleton(input));
                    }
                }
        ).exceptionally(ex -> {
            log.error("DimAsyncFunction failed for table={}, key={}", getTableName(), key, ex);
            resultFuture.completeExceptionally(ex);
            return null;
        });


    }
}
