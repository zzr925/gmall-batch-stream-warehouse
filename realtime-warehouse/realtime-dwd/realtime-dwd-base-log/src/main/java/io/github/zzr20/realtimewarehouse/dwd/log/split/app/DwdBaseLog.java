package io.github.zzr20.realtimewarehouse.dwd.log.split.app;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.base.BaseApp;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.DateFormatUtil;
import io.github.zzr20.realtimewarehouse.common.util.FlinkSinkUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.flink.streaming.api.functions.ProcessFunction;

import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.HashMap;
import java.util.Map;

//zk,kafka,flume
public class DwdBaseLog extends BaseApp {

    private final String START = "start";
    private final String ERR = "err";
    private final String DISPLAY = "display";
    private final String ACTION = "action";
    private final String PAGE = "page";
    public static void main(String[] args) throws Exception {
        new DwdBaseLog().start(10011,4,"dwd_base_log", Constant.TOPIC_LOG);
    }
    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> stream) {
        //TODO 对流中的数据类型进行转化，并做简单的ETL
        //定义测输出流标签
        OutputTag<String> dirtyTag = new OutputTag<String>("dirtyTag"){};
        //ETL
        SingleOutputStreamOperator<JSONObject> jsonObjDS = stream.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                        try {
                            JSONObject jsonObj = JSON.parseObject(jsonStr);
                            //如果在转化的过程，没有发生异常，说明是标准的json数据，见数据向下游传递
                            out.collect(jsonObj);
                        } catch (Exception e) {
                            //如果在转化的过程，发生异常，说明是脏数据，将其放到侧输出流中
                            ctx.output(dirtyTag, jsonStr);
                        }


                    }
                }
        );
        SideOutputDataStream<String> dirtyDS = jsonObjDS.getSideOutput(dirtyTag);
        //将测输出流中的脏数据写到kafka主题中
        KafkaSink<String> kafkaSink = FlinkSinkUtil.getkafkaSink("dirty_data", "dwd_base_log_dirty");
        dirtyDS.sinkTo(kafkaSink);

        //TODO 对新老访客标记进行修复
        SingleOutputStreamOperator<JSONObject> fixedDS = fixednewandold(jsonObjDS);
        //TODO 分流 错误日志->错误侧输出流 启动日志->启动侧输出流 曝光日志->曝光侧输出流 动作日志->动作侧输出流 页面日志->主流
        Map<String, DataStream<String>> streamMap = splitStream(fixedDS);
        //TODO 将不同流的数据写到kafka的不同主题中
        writeTokafka(streamMap);

    }

    private SingleOutputStreamOperator<JSONObject> fixednewandold(SingleOutputStreamOperator<JSONObject> jsonObjDS) {
        //按照设备id进行分组
        KeyedStream<JSONObject, String> keyedDS = jsonObjDS.keyBy(jsonObj -> jsonObj.getJSONObject("common").getString("mid"));
        //使用Flink的状态编程完成修复
        SingleOutputStreamOperator<JSONObject> fixedDS = keyedDS.map(
                new RichMapFunction<JSONObject, JSONObject>() {
                    private ValueState<String> lastVisitDataState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<String> valueStateDescriptor =
                                new ValueStateDescriptor<>("lastVisitDataState", String.class);
                        valueStateDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Time.days(1))
                                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                                .build());
                        lastVisitDataState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public JSONObject map(JSONObject jsonObj) throws Exception {
                        String isNew = jsonObj.getJSONObject("common").getString("is_new");
                        String lastVisitData = lastVisitDataState.value();
                        Long ts = jsonObj.getLong("ts");
                        String curVisitDate = DateFormatUtil.tsToDate(ts);

                        if ("1".equals(isNew)) {
                            //如果is_new的值为1
                            if (StringUtils.isEmpty(lastVisitData)) {
                                //如果键控状态为null，认为本次是该访客首次访问 APP，将日志中 ts 对应的日期更新到状态中，不对 is_new 字段做修改；
                                //如果键控状态不为 null，且首次访问日期是当日，说明访问的是新访客，不做操作；
                                lastVisitDataState.update(curVisitDate);
                            } else {
                                //如果键控状态不为null，且首次访问日期不是当日，说明访问的是老访客，将 is_new 字段置为 0；
                                if (!lastVisitData.equals(curVisitDate)) {
                                    isNew = "0";
                                    jsonObj.getJSONObject("common").put("is_new", isNew);
                                }
                            }
                        } else {
                            //如果 is_new 的值为 0
                            //如果键控状态为 null，说明访问 APP 的是老访客但本次是该访客的页面日志首次进入程序。当前端新老访客状态标记丢失时，日志进入程序被判定为新访客，Flink 程序就可以纠正被误判的访客状态标记，只要将状态中的日期设置为今天之前即可。本程序选择将状态更新为昨日；
                            //如果键控状态不为 null，说明程序已经维护了首次访问日期，不做操作。
                            if (StringUtils.isEmpty(lastVisitData)) {
                                String yesterday = DateFormatUtil.tsToDate(ts - 24 * 60 * 60 * 1000);
                                lastVisitDataState.update(yesterday);

                            }

                        }
                        return jsonObj;
                    }
                }
        );
        //fixedDS.print();
        return fixedDS;
    }

    private void writeTokafka(Map<String, DataStream<String>> streamMap) {
        streamMap.get(PAGE).sinkTo(FlinkSinkUtil.getkafkaSink(Constant.TOPIC_DWD_TRAFFIC_PAGE, "dwd_base_log_page"));
        streamMap.get(ERR).sinkTo(FlinkSinkUtil.getkafkaSink(Constant.TOPIC_DWD_TRAFFIC_ERR, "dwd_base_log_err"));
        streamMap.get(START).sinkTo(FlinkSinkUtil.getkafkaSink(Constant.TOPIC_DWD_TRAFFIC_START, "dwd_base_log_start"));
        streamMap.get(DISPLAY).sinkTo(FlinkSinkUtil.getkafkaSink(Constant.TOPIC_DWD_TRAFFIC_DISPLAY, "dwd_base_log_display"));
        streamMap.get(ACTION).sinkTo(FlinkSinkUtil.getkafkaSink(Constant.TOPIC_DWD_TRAFFIC_ACTION, "dwd_base_log_action"));
    }

    private Map<String, DataStream<String>> splitStream(SingleOutputStreamOperator<JSONObject> fixedDS) {
        //定义侧输出流标签
        OutputTag<String> errTag = new OutputTag<String>("errTag"){};
        OutputTag<String> startTag = new OutputTag<String>("startTag"){};
        OutputTag<String> displayTag = new OutputTag<String>("displayTag"){};
        OutputTag<String> pageTag = new OutputTag<String>("pageTag"){};
        OutputTag<String> actionTag = new OutputTag<String>("actionTag"){};
        //分流
        SingleOutputStreamOperator<String> pageDS = fixedDS.process(
                new ProcessFunction<JSONObject, String>() {

                    @Override
                    public void processElement(JSONObject jsonObj, ProcessFunction<JSONObject, String>.Context ctx, Collector<String> out) throws Exception {
                        JSONObject errjsonObj = jsonObj.getJSONObject("err");
                        if (errjsonObj != null) {
                            ctx.output(errTag, jsonObj.toJSONString());
                            jsonObj.remove("err");
                        }
                        JSONObject startjsonObj = jsonObj.getJSONObject("start");
                        if (startjsonObj != null) {
                            ctx.output(startTag, startjsonObj.toJSONString());
                        } else {
                            JSONObject commonjsonObj = jsonObj.getJSONObject("common");
                            JSONObject pagejsonObj = jsonObj.getJSONObject("page");
                            Long ts = jsonObj.getLong("ts");
                            JSONArray displayarr = jsonObj.getJSONArray("displays");
                            if (displayarr != null && displayarr.size() > 0) {
                                //遍历当前页面的所有曝光信息
                                for (int i = 0; i < displayarr.size(); i++) {
                                    JSONObject displayarrJSONObject = displayarr.getJSONObject(i);
                                    //定义一个新的JSON对象，用于封装遍历出来的曝光数据
                                    JSONObject newDisplayjsonObj = new JSONObject();
                                    newDisplayjsonObj.put("common", commonjsonObj);
                                    newDisplayjsonObj.put("page", pagejsonObj);
                                    newDisplayjsonObj.put("ts", ts);
                                    newDisplayjsonObj.put("display", displayarrJSONObject);
                                    ctx.output(displayTag, newDisplayjsonObj.toJSONString());
                                }
                                jsonObj.remove("displays");
                            }
                            //动作日志
                            JSONArray actionArr = jsonObj.getJSONArray("actions");
                            if (actionArr != null && actionArr.size() > 0) {
                                for (int i = 0; i < actionArr.size(); i++) {
                                    JSONObject actionjsonObj = actionArr.getJSONObject(i);
                                    JSONObject newActionjsonObj = new JSONObject();
                                    newActionjsonObj.put("common", commonjsonObj);
                                    newActionjsonObj.put("action", actionjsonObj);
                                    newActionjsonObj.put("page", pagejsonObj);
                                    newActionjsonObj.put("ts", ts);
                                    ctx.output(actionTag, newActionjsonObj.toJSONString());
                                }
                                jsonObj.remove("actions");
                            }
                            //页面日志
                            out.collect(jsonObj.toJSONString());
                        }

                    }
                }
        );
        SideOutputDataStream<String> errDS = pageDS.getSideOutput(errTag);
        SideOutputDataStream<String> startDS = pageDS.getSideOutput(startTag);
        SideOutputDataStream<String> displayDS = pageDS.getSideOutput(displayTag);
        SideOutputDataStream<String> actionDS = pageDS.getSideOutput(actionTag);
        Map<String, DataStream<String>> streamMap = new HashMap<>();
        streamMap.put(ERR,errDS);
        streamMap.put(START,startDS);
        streamMap.put(DISPLAY,displayDS);
        streamMap.put(ACTION,actionDS);
        streamMap.put(PAGE,pageDS);
        return streamMap;
    }

}
