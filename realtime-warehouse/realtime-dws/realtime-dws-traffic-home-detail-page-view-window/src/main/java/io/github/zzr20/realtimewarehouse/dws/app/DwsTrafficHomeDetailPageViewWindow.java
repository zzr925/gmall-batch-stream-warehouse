package io.github.zzr20.realtimewarehouse.dws.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.TrafficHomeDetailPageViewBean;
import io.github.zzr20.realtimewarehouse.common.bean.TrafficPageViewBean;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.AllWindowedStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.AllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

//首页，详情页独立访客聚合计算
public class DwsTrafficHomeDetailPageViewWindow extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwsTrafficHomeDetailPageViewWindow().start(
                10023,
                4,
                "dws_traffic_home_detail_page_view_window",
                Constant.TOPIC_DWD_TRAFFIC_PAGE
        );
    }
    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 进行数据转换 jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.map(JSON::parseObject);
        //TODO 过滤首页以及详情页
        SingleOutputStreamOperator<JSONObject> filterDS = jsonObjDS.filter(
                new FilterFunction<JSONObject>() {

                    @Override
                    public boolean filter(JSONObject jsonObject) throws Exception {
                        String pageid = jsonObject.getJSONObject("page").getString("page_id");
                        return "home".equals(pageid) || "good_detail".equals(pageid);
                    }
                }
        );
        //filterDS.print();
        //TODO 指定watermark以及提取事件时间字段
        SingleOutputStreamOperator<JSONObject> watermarkDS = filterDS.assignTimestampsAndWatermarks(
                WatermarkStrategy
                        .<JSONObject>forBoundedOutOfOrderness(Duration.ofSeconds(Constant.dwsOutOfOrderSeconds()))
                        .withIdleness(Duration.ofSeconds(15))
                        .withTimestampAssigner(
                                new SerializableTimestampAssigner<JSONObject>() {
                                    @Override
                                    public long extractTimestamp(JSONObject jsonObj, long recordTimestamp) {
                                        return jsonObj.getLong("ts");
                                    }
                                }
                        )
        );
        //TODO 按照mid进行分组
        KeyedStream<JSONObject, String> keyedByDS = watermarkDS.keyBy(jsonObj -> jsonObj.getJSONObject("common").getString("mid"));
        //TODO 使用flink的状态编程，判读是否为独立访客，并将结果封装为实体类对象
        SingleOutputStreamOperator<TrafficHomeDetailPageViewBean> beanDS = keyedByDS.process(
                new KeyedProcessFunction<String, JSONObject, TrafficHomeDetailPageViewBean>() {
                    private MapState<String, Boolean> homeVisitedDatesState;
                    private MapState<String, Boolean> goodDetailVisitedDatesState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        MapStateDescriptor<String, Boolean> homeDescriptor = new MapStateDescriptor<>("homeVisitedDatesState", String.class, Boolean.class);
                        homeDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.days(1)).build());
                        homeVisitedDatesState = getRuntimeContext().getMapState(homeDescriptor);

                        MapStateDescriptor<String, Boolean> goodDetailDescriptor = new MapStateDescriptor<>("goodDetailVisitedDatesState", String.class, Boolean.class);
                        goodDetailDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.days(1)).build());
                        goodDetailVisitedDatesState = getRuntimeContext().getMapState(goodDetailDescriptor);
                    }

                    @Override
                    public void processElement(JSONObject jsonObj, KeyedProcessFunction<String, JSONObject, TrafficHomeDetailPageViewBean>.Context ctx, Collector<TrafficHomeDetailPageViewBean> out) throws Exception {
                        String pageid = jsonObj.getJSONObject("page").getString("page_id");
                        Long ts = jsonObj.getLong("ts");
                        String curvisitdate = DateFormatUtil.tsToDate(ts);
                        Long homeUvct = 0L;
                        Long goodUvct = 0L;

                        if ("home".equals(pageid)) {
                            if (!homeVisitedDatesState.contains(curvisitdate)) {
                                homeUvct = 1L;
                                homeVisitedDatesState.put(curvisitdate, Boolean.TRUE);
                            }
                        } else {
                            if (!goodDetailVisitedDatesState.contains(curvisitdate)) {
                                goodUvct = 1L;
                                goodDetailVisitedDatesState.put(curvisitdate, Boolean.TRUE);
                            }
                        }
                        if (homeUvct != 0L || goodUvct != 0L) {
                            out.collect(new TrafficHomeDetailPageViewBean("", "", "", homeUvct, goodUvct, ts));
                        }
                    }
                }
        );
        //beanDS.print();
        //TODO 开窗
        AllWindowedStream<TrafficHomeDetailPageViewBean, TimeWindow> windowDS = beanDS.windowAll(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.seconds(10)));
        //TODO 聚合
        SingleOutputStreamOperator<TrafficHomeDetailPageViewBean> reduceDS = windowDS.reduce(
                new ReduceFunction<TrafficHomeDetailPageViewBean>() {

                    @Override
                    public TrafficHomeDetailPageViewBean reduce(TrafficHomeDetailPageViewBean value1, TrafficHomeDetailPageViewBean value2) throws Exception {
                        value1.setHomeUvCt(value1.getHomeUvCt() + value2.getHomeUvCt());
                        value1.setGoodDetailUvCt(value1.getGoodDetailUvCt() + value2.getGoodDetailUvCt());
                        return value1;
                    }
                },
                new AllWindowFunction<TrafficHomeDetailPageViewBean, TrafficHomeDetailPageViewBean, TimeWindow>() {
                    @Override
                    public void apply(TimeWindow window, Iterable<TrafficHomeDetailPageViewBean> values, Collector<TrafficHomeDetailPageViewBean> out) throws Exception {
                        TrafficHomeDetailPageViewBean viewBean = values.iterator().next();
                        String stt = DateFormatUtil.tsToDateTime(window.getStart());
                        String edt = DateFormatUtil.tsToDateTime(window.getEnd());
                        String curDate = DateFormatUtil.tsToDate(window.getStart());
                        viewBean.setStt(stt);
                        viewBean.setEdt(edt);
                        viewBean.setCurDate(curDate);
                        out.collect(viewBean);
                    }
                }
        );
        //TODO 将结果写到doris
        reduceDS
                .map(new beantojsonStrFunction<TrafficHomeDetailPageViewBean>())
                .sinkTo(FlinkSinkUtil.getDorisSink("dws_traffic_home_detail_page_view_window"));
    }
}
