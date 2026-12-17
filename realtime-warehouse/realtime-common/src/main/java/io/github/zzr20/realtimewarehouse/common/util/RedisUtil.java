package io.github.zzr20.realtimewarehouse.common.util;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public class RedisUtil {
    private static JedisPool jedisPool;
    static {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMinIdle(5);
        poolConfig.setMaxTotal(100);
        poolConfig.setMaxIdle(5);
        poolConfig.setMaxWaitMillis(2000);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setBlockWhenExhausted(true);
        jedisPool = new JedisPool(poolConfig, Constant.REDIS_HOST, Constant.REDIS_PORT, 10000, null, Constant.REDIS_DATABASE);
    }

    //获取Jedis
    public static Jedis getJedis(){
        System.out.println("------获取Jedis客户端------");
        Jedis jedis = jedisPool.getResource();
        return jedis;
    }
    //关闭Jedis
    public static void closeJedis(Jedis jedis){
        System.out.println("------关闭Jedis客户端------");
        if(jedis != null){
            jedis.close();
        }
    }

    //获取异步操作redis的连接对象
    public  static StatefulRedisConnection<String,String> getRedisAsyncConnection(){
        System.out.println("------获取异步操作redis的客户端------");
        RedisClient redisClient = RedisClient.create("redis://" + Constant.REDIS_HOST + ":" + Constant.REDIS_PORT + "/" + Constant.REDIS_DATABASE);
        return redisClient.connect();
    }
    //关闭异步操作redis的连接对象
    public  static void closeRedisConnection(StatefulRedisConnection<String,String>  redisAsyncConn){
        System.out.println("------关闭异步操作redis的客户端------");
        if (redisAsyncConn != null && redisAsyncConn.isOpen()) {
            redisAsyncConn.close();
        }
    }
    //异步从redis中取数据
    public static JSONObject readDimAsync(StatefulRedisConnection<String,String>  redisAsync,String tableName,String id){
        if (!Constant.REDIS_CACHE_ENABLED) {
            return null;
        }
        RedisAsyncCommands<String, String> asyncCommands = redisAsync.async();
        String key = getkey(tableName,id);
        try {
            String dimJsonStr = asyncCommands.get(key).get();
            if (dimJsonStr != null && !dimJsonStr.isEmpty()) {
                JSONObject dimjsonObj = JSON.parseObject(dimJsonStr);
                return dimjsonObj;
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return null;
    }
    //异步向redis中写数据
    public static void writeDimAsync(StatefulRedisConnection<String,String>  redisAsync,String tableName,String id,JSONObject dimjsonObj){
        if (!Constant.REDIS_CACHE_ENABLED || dimjsonObj == null) {
            return;
        }
        RedisAsyncCommands<String, String> asyncCommands = redisAsync.async();
        String key = getkey(tableName,id);
        asyncCommands.setex(key,24*60*60,dimjsonObj.toJSONString());
    }

    //从redis中取数据
    public static JSONObject readDim(Jedis jedis,String tableName,String id){
        if (!Constant.REDIS_CACHE_ENABLED) {
            return null;
        }
        //拼接key
        String key = getkey(tableName, id);
        String dimjsonStr = jedis.get(key);
        if (dimjsonStr != null && !dimjsonStr.isEmpty()) {
            JSONObject dimjsonObj = JSON.parseObject(dimjsonStr);
            return dimjsonObj;
        }
        return null;
    }

    public static String getkey(String tableName, String id) {
        String key = tableName + ":" + id;
        return key;
    }
    //向redis中放数据

    public static void writeDim(Jedis jedis,String tableName,String id,JSONObject dimjsonObj){
        if (!Constant.REDIS_CACHE_ENABLED || dimjsonObj == null) {
            return;
        }
        String key = getkey(tableName, id);
        jedis.setex(key,24*60*60,dimjsonObj.toJSONString());
    }

    public static void main(String[] args) {
        Jedis jedis = getJedis();
        String pong =  jedis.ping();
        System.out.println(pong);
        closeJedis(jedis);
    }
}
