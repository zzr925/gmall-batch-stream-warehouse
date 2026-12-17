package io.github.zzr20.realtimewarehouse.dws.app;

//sku粒度下单过程业务聚合
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.CartAddUuBean;
import io.github.zzr20.realtimewarehouse.common.bean.TradeSkuOrderBean;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.function.DimAsyncFunction;
import io.github.zzr20.realtimewarehouse.common.function.DimMapFunction;
import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import io.github.zzr20.realtimewarehouse.common.util.HBaseUtil;
import io.github.zzr20.realtimewarehouse.common.util.RedisUtil;
import io.lettuce.core.api.StatefulRedisConnection;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Connection;
import redis.clients.jedis.Jedis;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

public class DwsTradeSkuOrderWindow extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwsTradeSkuOrderWindow().start(
                10029,
                4,
                "dws_trade_sku_order_window",
                Constant.TOPIC_DWD_TRADE_ORDER_DETAIL
        );
    }
    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 过滤空消息，类型转换 jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        if (jsonStr != null) {
                            JSONObject jsonObj = JSONObject.parseObject(jsonStr);
                            if (jsonObj.getString("id") != null && jsonObj.getString("sku_id") != null) {
                                out.collect(jsonObj);
                            }
                        }
                    }
                }
        );
        //jsonObjDS.print();
        //TODO 按照唯一键（订单明细id）进行分组
        KeyedStream<JSONObject, String> orderdetailID = jsonObjDS.keyBy(jsonObj -> jsonObj.getString("id"));
        //TODO 去重
        //状态+定时器 时效性变差 只向下游传递一条数据
        /*SingleOutputStreamOperator<JSONObject> distinctDS = orderdetailID.process(
                new KeyedProcessFunction<String, JSONObject, JSONObject>() {
                    private ValueState<JSONObject> lastjsonObjState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<JSONObject> valueStateDescriptor
                                = new ValueStateDescriptor<JSONObject>("lastJsonObjState", JSONObject.class);
                        lastjsonObjState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public void processElement(JSONObject jsonObj, KeyedProcessFunction<String, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        JSONObject lastjsonObj = lastjsonObjState.value();
                        if (lastjsonObj == null) {
                            //说明没有重复，将当前收到的这条json数据放到状态中，并进行5s后执行的定时器
                            lastjsonObjState.update(jsonObj);

                            long currentProcessingTime = ctx.timerService().currentProcessingTime();
                            ctx.timerService().registerEventTimeTimer(currentProcessingTime + 5000L);
                        } else {
                            //说明重复了，用当前数据的聚合时间和状态中的数据聚合时间进行比较，将时间大的放到状态中
                            String lastTS = lastjsonObj.getString("聚合时间戳");
                            String curTS = jsonObj.getString("聚合时间戳");
                            if (curTS.compareTo(lastTS) >= 0) {
                                lastjsonObjState.update(jsonObj);
                            }
                        }
                    }

                    @Override
                    public void onTimer(long timestamp, KeyedProcessFunction<String, JSONObject, JSONObject>.OnTimerContext ctx, Collector<JSONObject> out) throws Exception {
                        JSONObject jsonObject = lastjsonObjState.value();
                        out.collect(jsonObject);
                        lastjsonObjState.clear();
                    }
                }
        );*/
        //状态+抵消 时效性好  数据膨胀
        SingleOutputStreamOperator<JSONObject> distinctDS = orderdetailID.process(
                new KeyedProcessFunction<String, JSONObject, JSONObject>() {
                    private ValueState<JSONObject> lastjsonObjState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<JSONObject> valueStateDescriptor
                                = new ValueStateDescriptor<JSONObject>("lastJsonObjState", JSONObject.class);
                        valueStateDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.seconds(60)).build());
                        lastjsonObjState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public void processElement(JSONObject jsonObject, KeyedProcessFunction<String, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        JSONObject lastjsonObj = lastjsonObjState.value();
                        if (lastjsonObj != null) {
                            JSONObject retractCopy = new JSONObject();
                            retractCopy.putAll(lastjsonObj);
                            retractCopy.put("split_original_amount", safeBigDecimal(lastjsonObj, "split_original_amount").negate().toPlainString());
                            retractCopy.put("split_coupon_amount", safeBigDecimal(lastjsonObj, "split_coupon_amount").negate().toPlainString());
                            retractCopy.put("split_activity_amount", safeBigDecimal(lastjsonObj, "split_activity_amount").negate().toPlainString());
                            retractCopy.put("split_total_amount", safeBigDecimal(lastjsonObj, "split_total_amount").negate().toPlainString());
                            out.collect(retractCopy);
                        }

                        lastjsonObjState.update(jsonObject);
                        out.collect(jsonObject);
                    }
                }
        );
        //distinctDS.print();
        //TODO 指定watermark以及提取事件时间字段
        SingleOutputStreamOperator<JSONObject> watermarks = distinctDS.assignTimestampsAndWatermarks(
                WatermarkStrategy
                        .<JSONObject>forBoundedOutOfOrderness(Duration.ofSeconds(Constant.dwsOutOfOrderSeconds()))
                        .withIdleness(Duration.ofSeconds(15))
                        .withTimestampAssigner(
                                new SerializableTimestampAssigner<JSONObject>() {
                                    @Override
                                    public long extractTimestamp(JSONObject jsonObject, long recordTimestamp) {
                                        return DateFormatUtil.safeDateTimeToTs(
                                                jsonObject.getString("create_time"),
                                                jsonObject.getLongValue("ts") * 1000L
                                        );
                                    }
                                }
                        )

        );
        //TODO 再次进行类型转换 jsonObj->实体类对象
        SingleOutputStreamOperator<TradeSkuOrderBean> beanDS = watermarks.map(
                new MapFunction<JSONObject, TradeSkuOrderBean>() {
                    @Override
                    public TradeSkuOrderBean map(JSONObject jsonObj) throws Exception {
                        String skuId = jsonObj.getString("sku_id");
                        BigDecimal originalAmount = safeBigDecimal(jsonObj, "split_original_amount");
                        BigDecimal splitCouponAmount = safeBigDecimal(jsonObj, "split_coupon_amount");
                        BigDecimal splitActivityAmount = safeBigDecimal(jsonObj, "split_activity_amount");
                        BigDecimal splitTotalAmount = safeBigDecimal(jsonObj, "split_total_amount");
                        Long ts = DateFormatUtil.safeDateTimeToTs(
                                jsonObj.getString("create_time"),
                                jsonObj.getLongValue("ts") * 1000L
                        );
                        TradeSkuOrderBean orderBean = TradeSkuOrderBean.builder()
                                .skuId(skuId)
                                .originalAmount(originalAmount)
                                .couponReduceAmount(splitCouponAmount)
                                .activityReduceAmount(splitActivityAmount)
                                .orderAmount(splitTotalAmount)
                                .ts(ts)
                                .build();
                        return orderBean;
                    }
                }
        );
        //beanDS.print();
        //TODO 分组
        KeyedStream<TradeSkuOrderBean, String> skuidkeybyDS = beanDS.keyBy(TradeSkuOrderBean::getSkuId);
        //TODO 开窗
        WindowedStream<TradeSkuOrderBean, String, TimeWindow> windowedStream = skuidkeybyDS.window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.seconds(10)));
        //TODO 聚合
        SingleOutputStreamOperator<TradeSkuOrderBean> reduceDS = windowedStream.reduce(
                new ReduceFunction<TradeSkuOrderBean>() {
                    @Override
                    public TradeSkuOrderBean reduce(TradeSkuOrderBean value1, TradeSkuOrderBean value2) throws Exception {
                        value1.setOriginalAmount(value1.getOriginalAmount().add(value2.getOriginalAmount()));
                        value1.setCouponReduceAmount(value1.getCouponReduceAmount().add(value2.getCouponReduceAmount()));
                        value1.setActivityReduceAmount(value1.getActivityReduceAmount().add(value2.getActivityReduceAmount()));
                        value1.setOrderAmount(value1.getOrderAmount().add(value2.getOrderAmount()));
                        return value1;

                    }
                },
                new ProcessWindowFunction<TradeSkuOrderBean, TradeSkuOrderBean, String, TimeWindow>() {
                    @Override
                    public void process(String s, ProcessWindowFunction<TradeSkuOrderBean, TradeSkuOrderBean, String, TimeWindow>.Context context, Iterable<TradeSkuOrderBean> elements, Collector<TradeSkuOrderBean> out) throws Exception {
                        TradeSkuOrderBean orderBean = elements.iterator().next();
                        TimeWindow window = context.window();
                        String stt = DateFormatUtil.tsToDateTime(window.getStart());
                        String edt = DateFormatUtil.tsToDateTime(window.getEnd());
                        String curddate = DateFormatUtil.tsToDate(window.getStart());
                        orderBean.setStt(stt);
                        orderBean.setEdt(edt);
                        orderBean.setCurDate(curddate);
                        out.collect(orderBean);
                    }
                }
        );
        //reduceDS.print();
        //TODO 关联sku维度
        /*SingleOutputStreamOperator<TradeSkuOrderBean> skuinfoDS = reduceDS.map(
                new RichMapFunction<TradeSkuOrderBean, TradeSkuOrderBean>() {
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
                    public TradeSkuOrderBean map(TradeSkuOrderBean skuOrderBean) throws Exception {
                        //根据流中的对象获取要关联的维度得主健
                        String skuId = skuOrderBean.getSkuId();
                        //根据维度的主键到HBase维度表中获取对应的维度对象
                        JSONObject skuInfojsonObj = HBaseUtil.getRow(hbaseConn, Constant.HBASE_NAMESPACE, "dim_sku_info", skuId, JSONObject.class);
                        //将维度对象相关维度属性补充到流中对象上
                        //id,spu_id,price,sku_name,sku_desc,weight,tm_id,category3_id,sku_default_img,is_sale,create_time
                        skuOrderBean.setSpuId(skuInfojsonObj.getString("spu_id"));
                        skuOrderBean.setSkuName(skuInfojsonObj.getString("sku_name"));
                        skuOrderBean.setCategory3Id(skuInfojsonObj.getString("category3_id"));
                        skuOrderBean.setTrademarkId(skuInfojsonObj.getString("tm_id"));
                        return skuOrderBean;
                    }
                }
        );
        //skuinfoDS.print();*/

        /*SingleOutputStreamOperator<TradeSkuOrderBean> skuinfoDS = reduceDS.map(
                new RichMapFunction<TradeSkuOrderBean, TradeSkuOrderBean>() {
                    private Connection hbaseConn;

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
                    public TradeSkuOrderBean map(TradeSkuOrderBean orderBean) throws Exception {
                        //根据流中的对象获取要关联的维度得主健
                        String skuId = orderBean.getSkuId();
                        //根据维度主键先到redis中查询主键
                        JSONObject dimjsonObj
                                = RedisUtil.readDim(jedis, "dim_sku_info", skuId);

                        if(dimjsonObj!=null){
                            //如果在redis中找到相对应的维度数据，则返回
                            System.out.println("---从redis中查询维度数据---");
                        }else{
                            //如果没找到，到HBase中查询，在将结果放到redis缓存起来
                            dimjsonObj = HBaseUtil.getRow(hbaseConn,Constant.HBASE_NAMESPACE,"dim_sku_info",skuId,JSONObject.class);
                            if(dimjsonObj!=null){
                                System.out.println("---从hbase中查询维度数据---");
                                RedisUtil.writeDim(jedis, "dim_sku_info", skuId,dimjsonObj);
                            }else {
                                System.out.println("---没有找到要关联的数据---");
                            }
                        }

                        //将维度对象相关维度属性补充到流中对象上
                        if(dimjsonObj!=null){
                            orderBean.setSpuId(dimjsonObj.getString("spu_id"));
                            orderBean.setSkuName(dimjsonObj.getString("sku_name"));
                            orderBean.setCategory3Id(dimjsonObj.getString("category3_id"));
                            orderBean.setTrademarkId(dimjsonObj.getString("tm_id"));
                        }
                        return orderBean;
                    }
                }
        );
        //skuinfoDS.print();*/
        //使用旁路缓存模板
        /*SingleOutputStreamOperator<TradeSkuOrderBean> skuInfoDS = reduceDS.map(
                new DimMapFunction<TradeSkuOrderBean>() {
                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setSpuId(dimjsonObj.getString("spu_id"));
                        obj.setSkuName(dimjsonObj.getString("sku_name"));
                        obj.setCategory3Id(dimjsonObj.getString("category3_id"));
                        obj.setTrademarkId(dimjsonObj.getString("tm_id"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_sku_info";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getSkuId();
                    }
                }
        );*/

        //使用异步IO
        //将异步I/O操作应用于DataStream作为DataStream的一次转换操作
        /*SingleOutputStreamOperator<TradeSkuOrderBean> whithSkuIdDS = AsyncDataStream.orderedWait(
                reduceDS,
                //如何发送异步请求，实现分发请求的AsyncFunction
                new AsyncFunction<TradeSkuOrderBean, TradeSkuOrderBean>() {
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
                    public void asyncInvoke(TradeSkuOrderBean input, ResultFuture<TradeSkuOrderBean> resultFuture) throws Exception {
                        String skuId = input.getSkuId();
                        JSONObject dimJsonObj = RedisUtil.readDimAsync(redisAsyncConnection, "dim_sku_info", skuId);
                        if (dimJsonObj != null) {
                            System.out.println("---从redis中查询维度数据---");
                        } else {
                            dimJsonObj = HBaseUtil.readDimAsync(hbaseAsyncConnection, Constant.HBASE_NAMESPACE, "dim_sku_info", skuId);
                            if (dimJsonObj != null) {
                                System.out.println("---从hbase中查询维度数据---");
                                RedisUtil.writeDimAsync(redisAsyncConnection, "dim_sku_info", skuId, dimJsonObj);
                            } else {
                                System.out.println("---没有找到要关联的数据---");
                            }

                            //将维度对象相关维度属性补充到流中对象上
                            if (dimJsonObj != null) {
                                input.setSpuId(dimJsonObj.getString("spu_id"));
                                input.setSkuName(dimJsonObj.getString("sku_name"));
                                input.setCategory3Id(dimJsonObj.getString("category3_id"));
                                input.setTrademarkId(dimJsonObj.getString("tm_id"));
                            }
                            resultFuture.complete(Collections.singleton(input));
                        }
                    }
                },
                60,
                TimeUnit.SECONDS
        );*/

        SingleOutputStreamOperator<TradeSkuOrderBean> withSkuInfoDS = AsyncDataStream.unorderedWait(
                reduceDS,
                new DimAsyncFunction<TradeSkuOrderBean>() {

                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setSpuId(dimjsonObj.getString("spu_id"));
                        obj.setSkuName(dimjsonObj.getString("sku_name"));
                        obj.setCategory3Id(dimjsonObj.getString("category3_id"));
                        obj.setTrademarkId(dimjsonObj.getString("tm_id"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_sku_info";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getSkuId();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //withSkuInfoDS.print();
        //TODO 关联spu维度
        /*SingleOutputStreamOperator<TradeSkuOrderBean> spuinfoDS = whithSkuIdDS.map(
                new RichMapFunction<TradeSkuOrderBean, TradeSkuOrderBean>() {
                    private Connection hbaseConn;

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
                    public TradeSkuOrderBean map(TradeSkuOrderBean value) throws Exception {
                        String spuId = value.getSpuId();
                        JSONObject dimSpuInfo = RedisUtil.readDim(jedis, "dim_spu_info", spuId);
                        if (dimSpuInfo != null) {
                            System.out.println("---从redis中查询维度数据---");
                        } else {
                            dimSpuInfo = HBaseUtil.getRow(hbaseConn, Constant.HBASE_NAMESPACE, "dim_spu_info", spuId, JSONObject.class);
                            if (dimSpuInfo != null) {
                                System.out.println("---从hbase中查询维度数据---");
                                RedisUtil.writeDim(jedis, "dim_spu_info", spuId, dimSpuInfo);
                            } else {
                                System.out.println("---没有找到要关联的数据---");
                            }
                        }
                        //id,spu_name,description,category3_id,tm_id
                        if (dimSpuInfo != null) {
                            value.setSpuName(dimSpuInfo.getString("spu_name"));
                        }
                        return value;
                    }
                }
        );
        spuinfoDS.print();
        SingleOutputStreamOperator<TradeSkuOrderBean> withSpuIdDS = AsyncDataStream.orderedWait(
                whithSkuIdDS,
                new AsyncFunction<TradeSkuOrderBean, TradeSkuOrderBean>() {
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
                    public void asyncInvoke(TradeSkuOrderBean input, ResultFuture<TradeSkuOrderBean> resultFuture) throws Exception {
                        String spuId = input.getSpuId();
                        JSONObject dimJsonObj = RedisUtil.readDimAsync(redisAsyncConnection, "dim_spu_info", spuId);
                        if (dimJsonObj != null) {
                            System.out.println("---从redis中查询维度数据---");
                        } else {
                            dimJsonObj = HBaseUtil.readDimAsync(hbaseAsyncConnection, Constant.HBASE_NAMESPACE, "dim_spu_info", spuId);
                            if (dimJsonObj != null) {
                                System.out.println("---从hbase中查询维度数据---");
                                RedisUtil.writeDimAsync(redisAsyncConnection, "dim_spu_info", spuId, dimJsonObj);
                            } else {
                                System.out.println("---没有找到要关联的数据---");
                            }
                        }
                        if (dimJsonObj != null) {
                            input.setSpuName(dimJsonObj.getString("spu_name"));
                        }
                        resultFuture.complete(Collections.singleton(input));
                    }
                },
                60,
                TimeUnit.SECONDS
        );*/
        SingleOutputStreamOperator<TradeSkuOrderBean> withSpuInfoDS = AsyncDataStream.unorderedWait(
                withSkuInfoDS,
                new DimAsyncFunction<TradeSkuOrderBean>() {

                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setSpuName(dimjsonObj.getString("spu_name"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_spu_info";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getSpuId();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //TODO 关联tm维度
        SingleOutputStreamOperator<TradeSkuOrderBean> withTrademarkDS = AsyncDataStream.unorderedWait(
                withSpuInfoDS,
                new DimAsyncFunction<TradeSkuOrderBean>() {
                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setTrademarkName(dimjsonObj.getString("tm_name"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_base_trademark";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getTrademarkId();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //TODO 关联category3维度
        SingleOutputStreamOperator<TradeSkuOrderBean> withC3DS = AsyncDataStream.unorderedWait(
                withTrademarkDS,
                new DimAsyncFunction<TradeSkuOrderBean>() {
                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setCategory3Name(dimjsonObj.getString("name"));
                        obj.setCategory2Id(dimjsonObj.getString("category2_id"));

                    }

                    @Override
                    public String getTableName() {
                        return "dim_base_category3";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getCategory3Id();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //TODO 关联category2维度
        SingleOutputStreamOperator<TradeSkuOrderBean> withC2DS = AsyncDataStream.unorderedWait(
                withC3DS,
                new DimAsyncFunction<TradeSkuOrderBean>() {
                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setCategory2Name(dimjsonObj.getString("name"));
                        obj.setCategory1Id(dimjsonObj.getString("category1_id"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_base_category2";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getCategory2Id();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //TODO 关联category1维度
        SingleOutputStreamOperator<TradeSkuOrderBean> withC1DS = AsyncDataStream.unorderedWait(
                withC2DS,
                new DimAsyncFunction<TradeSkuOrderBean>() {
                    @Override
                    public void addDims(TradeSkuOrderBean obj, JSONObject dimjsonObj) {
                        obj.setCategory1Name(dimjsonObj.getString("name"));
                    }

                    @Override
                    public String getTableName() {
                        return "dim_base_category1";
                    }

                    @Override
                    public String getRowkey(TradeSkuOrderBean obj) {
                        return obj.getCategory1Id();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //withC1DS.print();
        //TODO 写到doris
        withC1DS
                .map(new beantojsonStrFunction<TradeSkuOrderBean>())
                .sinkTo(FlinkSinkUtil.getDorisSink("dws_trade_sku_order_window"));

    }

    private static BigDecimal safeBigDecimal(JSONObject obj, String key) {
        if (obj == null) {
            return BigDecimal.ZERO;
        }
        String raw = obj.getString(key);
        if (raw == null || raw.trim().isEmpty()) {
            return BigDecimal.ZERO;
        }
        return new BigDecimal(raw.trim());
    }
}
