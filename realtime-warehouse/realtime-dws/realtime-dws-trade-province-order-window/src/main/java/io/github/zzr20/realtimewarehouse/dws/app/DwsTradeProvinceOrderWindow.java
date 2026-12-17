package io.github.zzr20.realtimewarehouse.dws.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.TradeProvinceOrderBean;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.function.DimAsyncFunction;
import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashSet;
import java.util.concurrent.TimeUnit;

public class DwsTradeProvinceOrderWindow extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwsTradeProvinceOrderWindow().start(
                10020,
                4,
                "dws_trade_province_order_window",
                Constant.TOPIC_DWD_TRADE_ORDER_DETAIL
        );
    }

    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 1.过滤空数据，并对流中的数据进行类型转换  jsonStr->jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        if (jsonStr != null) {
                            JSONObject jsonObject = JSON.parseObject(jsonStr);
                            if (jsonObject.getString("id") != null
                                    && jsonObject.getString("province_id") != null
                                    && jsonObject.getString("order_id") != null) {
                                out.collect(jsonObject);
                            }
                        }
                    }
                }
        );
        //jsonObjDS.print();
        //TODO 2. 按照唯一键（订单明细id）进行分组
        KeyedStream<JSONObject, String> orderdetailKeyedDS
                = jsonObjDS.keyBy(jsonObj -> jsonObj.getString("id"));
        //TODO 3.去重
        SingleOutputStreamOperator<JSONObject> distinctDS = orderdetailKeyedDS.process(
                new KeyedProcessFunction<String, JSONObject, JSONObject>() {
                    private ValueState<JSONObject> lastjsonObjState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<JSONObject> valueStateDescriptor
                                = new ValueStateDescriptor<>("lastjsonObjState", JSONObject.class);
                        valueStateDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.seconds(60)).build());
                        lastjsonObjState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public void processElement(JSONObject jsonObj, KeyedProcessFunction<String, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        JSONObject lastjsonObj = lastjsonObjState.value();
                        if (lastjsonObj != null) {
                            JSONObject retractCopy = new JSONObject();
                            retractCopy.putAll(lastjsonObj);
                            retractCopy.put("split_total_amount", safeBigDecimal(lastjsonObj, "split_total_amount").negate().toPlainString());
                            retractCopy.put("_retract", true);
                            out.collect(retractCopy);
                        }
                        lastjsonObjState.update(jsonObj);
                        out.collect(jsonObj);
                    }
                }
        );
        //distinctDS.print();
        //TODO 4. 定义Watermark以及事件时间字段
        SingleOutputStreamOperator<JSONObject> watermarkDS = distinctDS.assignTimestampsAndWatermarks(
                WatermarkStrategy
                        .<JSONObject>forBoundedOutOfOrderness(Duration.ofSeconds(Constant.dwsOutOfOrderSeconds()))
                        .withIdleness(Duration.ofSeconds(15))
                        .withTimestampAssigner(
                                new SerializableTimestampAssigner<JSONObject>() {
                                    @Override
                                    public long extractTimestamp(JSONObject element, long recordTimestamp) {
                                        return DateFormatUtil.safeDateTimeToTs(
                                                element.getString("create_time"),
                                                element.getLongValue("ts") * 1000L
                                        );
                                    }
                                }
                        )
        );
        //TODO 5. 再次对流中的数据进行类型转换，jsonObj -> 实体类对象
        SingleOutputStreamOperator<TradeProvinceOrderBean> beanDS = watermarkDS.map(
                new MapFunction<JSONObject, TradeProvinceOrderBean>() {
                    @Override
                    public TradeProvinceOrderBean map(JSONObject value) throws Exception {
                        BigDecimal splitTotalAmount = safeBigDecimal(value, "split_total_amount");
                        String provinceId = value.getString("province_id");
                        String orderId = value.getString("order_id");
                        Long ts = DateFormatUtil.safeDateTimeToTs(
                                value.getString("create_time"),
                                value.getLongValue("ts") * 1000L
                        );
                        HashSet<String> isSet = new HashSet<>();
                        if (!value.getBooleanValue("_retract")) {
                            isSet.add(orderId);
                        }
                        TradeProvinceOrderBean orderBean = TradeProvinceOrderBean.builder()
                                .provinceId(provinceId)
                                .orderAmount(splitTotalAmount)
                                .orderIdSet(isSet)
                                .ts(ts)
                                .build();
                        return orderBean;
                    }
                }
        );
        //TODO 6. 分组
        KeyedStream<TradeProvinceOrderBean, String> provinceIdDS = beanDS.keyBy(TradeProvinceOrderBean::getProvinceId);
        //TODO 7. 开窗
        WindowedStream<TradeProvinceOrderBean, String, TimeWindow> windowedStream
                = provinceIdDS.window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.seconds(10)));
        //TODO 8. 聚合
        SingleOutputStreamOperator<TradeProvinceOrderBean> reduceDS = windowedStream.reduce(
                new ReduceFunction<TradeProvinceOrderBean>() {
                    @Override
                    public TradeProvinceOrderBean reduce(TradeProvinceOrderBean value1, TradeProvinceOrderBean value2) throws Exception {
                        value1.setOrderAmount(value1.getOrderAmount().add(value2.getOrderAmount()));
                        value1.getOrderIdSet().addAll(value2.getOrderIdSet());
                        return value1;
                    }
                },
                new WindowFunction<TradeProvinceOrderBean, TradeProvinceOrderBean, String, TimeWindow>() {
                    @Override
                    public void apply(String s, TimeWindow window, Iterable<TradeProvinceOrderBean> input, Collector<TradeProvinceOrderBean> out) throws Exception {
                        TradeProvinceOrderBean orderBean = input.iterator().next();
                        String stt = DateFormatUtil.tsToDateTime(window.getStart());
                        String edt = DateFormatUtil.tsToDateTime(window.getEnd());
                        String curdate = DateFormatUtil.tsToDate(window.getStart());
                        orderBean.setStt(stt);
                        orderBean.setEdt(edt);
                        orderBean.setCurDate(curdate);
                        orderBean.setOrderCount((long) orderBean.getOrderIdSet().size());
                        out.collect(orderBean);
                    }
                }
        );
        //reduceDS.print();
        //TODO 9. 关联省份维度
        SingleOutputStreamOperator<TradeProvinceOrderBean> withprovinceDS = AsyncDataStream.unorderedWait(
                reduceDS,
                new DimAsyncFunction<TradeProvinceOrderBean>() {
                    @Override
                    public void addDims(TradeProvinceOrderBean obj, JSONObject dimjsonObj) {
                        String name = dimjsonObj.getString("name");
                        obj.setProvinceName(name == null ? "" : name);
                    }

                    @Override
                    public String getTableName() {
                        return "dim_base_province";
                    }

                    @Override
                    public String getRowkey(TradeProvinceOrderBean obj) {
                        return obj.getProvinceId();
                    }
                },
                60,
                TimeUnit.SECONDS
        );
        //withprovinceDS.print();
        //TODO 10. 将关联的结果写到Doris中
        withprovinceDS
                .map(new beantojsonStrFunction<>())
                .sinkTo(FlinkSinkUtil.getDorisSink("dws_trade_province_order_window"));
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
