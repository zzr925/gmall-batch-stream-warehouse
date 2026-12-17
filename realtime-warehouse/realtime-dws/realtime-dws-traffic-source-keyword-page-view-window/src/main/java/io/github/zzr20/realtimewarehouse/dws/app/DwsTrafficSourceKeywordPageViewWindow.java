package io.github.zzr20.realtimewarehouse.dws.app;

import io.github.zzr20.realtimewarehouse.common.base.BaseSQLApp;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.SQLutil;
import io.github.zzr20.realtimewarehouse.dws.function.keywordUTDF;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.io.IOException;
import java.util.Locale;

public class DwsTrafficSourceKeywordPageViewWindow extends BaseSQLApp {
    public static void main(String[] args) throws IOException {
        new DwsTrafficSourceKeywordPageViewWindow().start(10021,4, "dws_traffic_source_keyword_page_view_window");
    }

    @Override
    public void handle(StreamTableEnvironment tableEnv) {
        //TODO 注册自定义函数到表执行环境中
        tableEnv.createTemporarySystemFunction("ik_analysis", keywordUTDF.class);
        //TODO 从页面日志事实表中读取数据，创建动态表，并指定watermask生成策略以及提取事件时间字段
        String source = SQLutil.getkafkaDDL(Constant.TOPIC_DWD_TRAFFIC_PAGE,
                System.getProperty("kafka.group.id", "dws_traffic_source_keyword_page_view_window"));
        if (Boolean.getBoolean("kafka.bounded")) {
            source = source.substring(0, source.lastIndexOf(')')) + ", 'scan.bounded.mode' = 'latest-offset')";
        }
        int delay = Constant.dwsOutOfOrderSeconds();
        String interval = String.format(Locale.ROOT, "interval '%d %02d:%02d:%02d' day to second",
                delay / 86400, (delay / 3600) % 24, (delay / 60) % 60, delay % 60);
        tableEnv.executeSql("create table page_log(" +
                " common map<string, string>, " +
                " page map<string, string>, " +
                " ts bigint, " +
                " et as to_timestamp_ltz(ts, 3), " +
                " watermark for et as et - " + interval + " " +
                ")" + source);
        //TODO 过滤出搜索行为 --page['last_page_id'] = 'search' and page['item_type'] = 'keyword' and page['item] is not null
        Table searchTable = tableEnv.sqlQuery("select " +
                "page['item'] fullword, " +
                "et " +
                "from page_log " +
                "where page['last_page_id'] = 'search' and page['item_type'] = 'keyword' and page['item'] is not null");
        //searchTable.execute().print();
        tableEnv.createTemporaryView("search_table",searchTable);
        //TODO 调用自定义函数完成分词，并和原表中的其他字段进行join
        Table splitTable = tableEnv.sqlQuery("SELECT keyword,et FROM search_table,\n" +
                "LATERAL TABLE(ik_analysis(fullword)) t(keyword)");
        tableEnv.createTemporaryView("split_table",splitTable);
        //tableEnv.executeSql("select * from split_table").print();
        //TODO 分组，开窗，聚合
        Table resTable = tableEnv.sqlQuery("SELECT  date_format(window_start, 'yyyy-MM-dd HH:mm:ss') stt,\n" +
                " date_format(window_end, 'yyyy-MM-dd HH:mm:ss') edt, \n" +
                " date_format(window_start, 'yyyy-MM-dd') cur_date, \n" +
                " keyword,\n" +
                " count(*) keyword_count\n" +
                "  FROM TABLE(TUMBLE(TABLE split_table, DESCRIPTOR(et), INTERVAL '10' second))\n" +
                "  GROUP BY window_start, window_end,keyword;");
        //resTable.execute().print();
        //TODO 将聚合的结果写到Doris中
        tableEnv.executeSql("create table dws_traffic_source_keyword_page_view_window(" +
                "  stt string, " +
                "  edt string, " +
                "  cur_date string, " +
                "  keyword string, " +
                "  keyword_count bigint " +
                ")with(" +
                " 'connector' = 'doris'," +
                " 'fenodes' = '" + Constant.DORIS_FE_NODES + "'," +
                "  'table.identifier' = '" + Constant.DORIS_DATABASE + ".dws_traffic_source_keyword_page_view_window'," +
                "  'username' = '" + Constant.DORIS_USERNAME + "'," +
                "  'password' = '" + Constant.DORIS_PASSWORD + "', " +
                "  'sink.properties.format' = 'json', " +
                "  'sink.enable.batch-mode' = '" + !Constant.DORIS_ENABLE_2PC + "', " +
                "  'sink.buffer-count' = '4', " +
                "  'sink.buffer-size' = '1048576'," +
                "  'sink.enable-2pc' = '" + Constant.DORIS_ENABLE_2PC + "', " +
                "  'sink.label-prefix' = '" + Constant.DORIS_LABEL_PREFIX + "_dws_traffic_source_keyword_page_view_window', " +
                "  'sink.properties.read_json_by_line' = 'true' " +
                ")");
        resTable.executeInsert("dws_traffic_source_keyword_page_view_window");

    }
}
