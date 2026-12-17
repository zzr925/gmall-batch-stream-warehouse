package io.github.zzr20.realtimewarehouse.dws.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.TrafficPageViewBean;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;


public class DwsTrafficVcChArIsNewPageViewWindow extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwsTrafficVcChArIsNewPageViewWindow().start(10022, 4, "dws_traffic_vc_ch_ar_is_new_page_view_window", Constant.TOPIC_DWD_TRAFFIC_PAGE);
    }
    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 对流中数据进行类型转换 jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.map(JSON::parseObject);
        //TODO 按照 (mid, ch) 进行分组，确保按渠道维度去重口径与离线 ads_traffic_stats_by_channel 一致
        KeyedStream<JSONObject, String> keyedBy = jsonObjDS.keyBy(jsonObj -> {
            JSONObject common = jsonObj.getJSONObject("common");
            return StringUtils.defaultString(common.getString("mid")) + "|" + StringUtils.defaultString(common.getString("ch"));
        });
        //TODO 再次对流中的数据进行类型转换 jsonObj ->实体类对象
        SingleOutputStreamOperator<TrafficPageViewBean> beanDS = keyedBy.map(
                new RichMapFunction<JSONObject, TrafficPageViewBean>() {
                    private MapState<String, Boolean> visitedDatesState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        MapStateDescriptor<String, Boolean> visitedDatesDescriptor = new MapStateDescriptor<>("visitedDatesState", String.class, Boolean.class);
                        visitedDatesDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.days(1)).build());
                        visitedDatesState = getRuntimeContext().getMapState(visitedDatesDescriptor);
                    }

                    @Override
                    public TrafficPageViewBean map(JSONObject jsonObj) throws Exception {
                        JSONObject common = jsonObj.getJSONObject("common");
                        JSONObject page = jsonObj.getJSONObject("page");
                        //获取当前访问日期
                        Long ts = jsonObj.getLong("ts");
                        String curvisitdate = DateFormatUtil.tsToDate(ts);

                        Long uvCt = 0L;
                        if (!visitedDatesState.contains(curvisitdate)) {
                            uvCt = 1L;
                            visitedDatesState.put(curvisitdate, Boolean.TRUE);
                        }

                        String lastPageId = page.getString("last_page_id");
                        Long svCt = StringUtils.isEmpty(lastPageId) ? 1L : 0L;

                        return new TrafficPageViewBean(
                                "",
                                "",
                                "",
                                common.getString("vc"),
                                common.getString("ch"),
                                common.getString("ar"),
                                common.getString("is_new"),
                                uvCt,
                                svCt,
                                1L,
                                page.getLong("during_time"),
                                ts
                        );
                    }
                }
        );
        //beanDS.print();
        //TODO 指定watermark以及提取事件时间字段
        SingleOutputStreamOperator<TrafficPageViewBean> WatermarkDS = beanDS.assignTimestampsAndWatermarks(
                WatermarkStrategy
                        .<TrafficPageViewBean>forBoundedOutOfOrderness(Duration.ofSeconds(Constant.dwsOutOfOrderSeconds()))
                        .withIdleness(Duration.ofSeconds(15))
                        .withTimestampAssigner(
                                new SerializableTimestampAssigner<TrafficPageViewBean>() {
                                    @Override
                                    public long extractTimestamp(TrafficPageViewBean bean, long recordTimestamp) {
                                        return bean.getTs();
                                    }
                                }
                        )
        );
        //TODO 分组 --按照统计的维度进行分组
        KeyedStream<TrafficPageViewBean, Tuple4<String, String, String, String>> dimkeybyDS = WatermarkDS.keyBy(
                new KeySelector<TrafficPageViewBean, Tuple4<String, String, String, String>>() {
                    @Override
                    public Tuple4<String, String, String, String> getKey(TrafficPageViewBean bean) throws Exception {
                        return Tuple4.of(bean.getVc(),
                                bean.getCh(),
                                bean.getAr(),
                                bean.getIsNew());
                    }
                }
        );
        //TODO 开窗
        //以滚动事件时间窗口为例
        //窗口对象创建时间：当属于这个窗口的第一个元素到来时创建窗口对象
        //窗口的起始结束时间（窗口为什么是左闭右开的）
        //向下取整： long start=TimeWindow.getWindowStartWithOffset(timestamp, (globalOffset + staggerOffset) % size, size);
        //窗口什么时候触发计算 window.maxTimestamp() <= ctx.getCurrentWatermark()
        //窗口什么时候关闭 watemark >= window.maxTimestamp() + allowedlateness
        WindowedStream<TrafficPageViewBean, Tuple4<String, String, String, String>, TimeWindow> windowDS
                = dimkeybyDS.window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.seconds(10)));
        //TODO 聚合计算
        SingleOutputStreamOperator<TrafficPageViewBean> reduceDS = windowDS.reduce(
                new ReduceFunction<TrafficPageViewBean>() {

                    @Override
                    public TrafficPageViewBean reduce(TrafficPageViewBean value1, TrafficPageViewBean value2) throws Exception {
                        value1.setPvCt(value1.getPvCt() + value2.getPvCt());
                        value1.setUvCt(value1.getUvCt() + value2.getUvCt());
                        value1.setSvCt(value1.getSvCt() + value2.getSvCt());
                        value1.setDurSum(value1.getDurSum() + value2.getDurSum());
                        return value1;
                    }
                },
                new WindowFunction<TrafficPageViewBean, TrafficPageViewBean, Tuple4<String, String, String, String>, TimeWindow>() {
                    @Override
                    public void apply(Tuple4<String, String, String, String> stringStringStringStringTuple4, TimeWindow window, Iterable<TrafficPageViewBean> input, Collector<TrafficPageViewBean> out) throws Exception {
                        TrafficPageViewBean pageViewBean = input.iterator().next();
                        String stt = DateFormatUtil.tsToDateTime(window.getStart());
                        String edt = DateFormatUtil.tsToDateTime(window.getEnd());
                        String curdate = DateFormatUtil.tsToDate(window.getStart());
                        pageViewBean.setStt(stt);
                        pageViewBean.setEdt(edt);
                        pageViewBean.setCur_date(curdate);
                        out.collect(pageViewBean);
                    }
                }
        );
        //TODO 将聚合结果写到doris中
        //reduceDS.addSink();
        reduceDS
                .map(new beantojsonStrFunction<TrafficPageViewBean>())
                .sinkTo(FlinkSinkUtil.getDorisSink("dws_traffic_vc_ch_ar_is_new_page_view_window"));

    }
}
