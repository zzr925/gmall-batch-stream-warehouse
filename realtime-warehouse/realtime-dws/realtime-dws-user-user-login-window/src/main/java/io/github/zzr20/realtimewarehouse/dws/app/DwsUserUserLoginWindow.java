package io.github.zzr20.realtimewarehouse.dws.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.bean.UserLoginBean;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;

import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.AllWindowedStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.AllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.windowing.windows.Window;
import org.apache.flink.util.Collector;

import java.time.Duration;

public class DwsUserUserLoginWindow extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DwsUserUserLoginWindow().start(
                10024,
                4,
                "dws_user_user_login_window",
                Constant.TOPIC_DWD_TRAFFIC_PAGE
        );
    }
    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 进行数据转换 jsonStr -> jsonObj
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.map(JSON::parseObject);
        //TODO 过滤用户登录行为
        SingleOutputStreamOperator<JSONObject> filterDS = jsonObjDS.filter(
                new FilterFunction<JSONObject>() {
                    @Override
                    public boolean filter(JSONObject jsonObj) throws Exception {
                        String uid = jsonObj.getJSONObject("common").getString("uid");
                        String lastpageid = jsonObj.getJSONObject("page").getString("last_page_id");
                        return StringUtils.isNotEmpty(uid) && ("login".equals(lastpageid) || "register".equals(lastpageid));
                    }
                }
        );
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
        //TODO 按照uid进行分组
        KeyedStream<JSONObject, String> keyedDS
                = watermarkDS.keyBy(jsonObj -> jsonObj.getJSONObject("common").getString("uid"));
        //TODO 使用flink的状态编程，判读是否为独立用户或者回流用户
        SingleOutputStreamOperator<UserLoginBean> beanDS = keyedDS.process(
                new KeyedProcessFunction<String, JSONObject, UserLoginBean>() {
                    private ValueState<String> lastLoginState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<String> valueStateDescriptor
                                = new ValueStateDescriptor<>("lastLoginState", String.class);
                        lastLoginState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public void processElement(JSONObject jsonObj, KeyedProcessFunction<String, JSONObject, UserLoginBean>.Context ctx, Collector<UserLoginBean> out) throws Exception {
                        String lastloginDate = lastLoginState.value();
                        Long ts = jsonObj.getLong("ts");
                        String curlogindate = DateFormatUtil.tsToDate(ts);

                        Long uuCt = 0L;
                        Long backCt = 0L;
                        if (StringUtils.isNotEmpty(lastloginDate)) {
                            //若状态中的末次登录日期不为 null，进一步判断。
                            if (!lastloginDate.equals(curlogindate)) {
                                //如果末次登录日期不等于当天日期则独立用户数 uuCt 记为 1，并将状态中的末次登录日期更新为当日，进一步判断。
                                uuCt = 1L;
                                lastLoginState.update(curlogindate);
                                //如果当天日期与末次登录日期之差大于等于8天则回流用户数backCt置为1。否则 backCt 置为 0。
                                Long day = (ts - DateFormatUtil.dateToTs(lastloginDate)) / (1000 * 60 * 60 * 24);
                                if (day >= 8) {
                                    backCt = 1L;
                                }
                            }
                        } else {
                            //如果状态中的末次登录日期为 null，将 uuCt 置为 1，backCt 置为 0，并将状态中的末次登录日期更新为当日。
                            uuCt = 1L;
                            lastLoginState.update(curlogindate);
                        }
                        if (uuCt != 0L || backCt != 0L) {
                            out.collect(new UserLoginBean("", "", "", backCt, uuCt, ts));
                        }

                    }
                }
        );
        //TODO 开窗
        AllWindowedStream<UserLoginBean, TimeWindow> windowDS
                = beanDS.windowAll(TumblingEventTimeWindows.of(Time.seconds(10)));
        //TODO 聚合
        SingleOutputStreamOperator<UserLoginBean> reduceDS = windowDS.reduce(
                new ReduceFunction<UserLoginBean>() {

                    @Override
                    public UserLoginBean reduce(UserLoginBean value1, UserLoginBean value2) throws Exception {
                        value1.setUuCt(Long.valueOf(value1.getUuCt() + value2.getUuCt()));
                        value1.setBackCt(Long.valueOf(value1.getBackCt() + value2.getBackCt()));
                        return value1;

                    }
                },
                new AllWindowFunction<UserLoginBean, UserLoginBean, TimeWindow>() {

                    @Override
                    public void apply(TimeWindow window, Iterable<UserLoginBean> values, Collector<UserLoginBean> out) throws Exception {
                        UserLoginBean bean = values.iterator().next();
                        String stt = DateFormatUtil.tsToDateTime(window.getStart());
                        String edt = DateFormatUtil.tsToDateTime(window.getEnd());
                        String curDate = DateFormatUtil.tsToDate(window.getStart());
                        bean.setStt(stt);
                        bean.setEdt(edt);
                        bean.setCurDate(curDate);
                        out.collect(bean);
                    }
                }
        );
        //TODO 将结果写到doris
        reduceDS
                .map(new beantojsonStrFunction<UserLoginBean>())
                .sinkTo(FlinkSinkUtil.getDorisSink("dws_user_user_login_window"));
    }
}
