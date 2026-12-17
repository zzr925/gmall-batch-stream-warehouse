package io.github.zzr20.realtimewarehouse.dwd.db.app;

import io.github.zzr20.realtimewarehouse.common.base.BaseSQLApp;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.SQLutil;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class DwdInteractionCommentInfo extends BaseSQLApp {
    public static void main(String[] args) {
        new DwdInteractionCommentInfo().start(10012,4,Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO);
    }
    @Override
    public void handle(StreamTableEnvironment tableEnv) {
        //TODO 从kafka的topic_db主题中读取数据，创建动态表  --kafka连接器
        readOdsdb(tableEnv,Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO);

        //TODO 过滤出评论数据  --where table = 'comment_info'  type = 'insert'
        Table common_Info = tableEnv.sqlQuery("select \n" +
                "       `data`['id'] id,\n" +
                "       `data`['user_id'] user_id,\n" +
                "       `data`['sku_id'] sku_id,\n" +
                "       `data`['appraise'] appraise,\n" +
                "       `data`['comment_txt'] common_text,\n" +
                "      ts,\n" +
                "      proc_time\n" +
                " from topic_db where `table` = 'comment_info' and `type` = 'insert' ");
        //common_Info.execute().print();
        //将表对象注册表执行环境中
        tableEnv.createTemporaryView("common_info", common_Info);
        //TODO 从hbase中读取字典数据，创建动态表 --hbase连接器
        readBasedic(tableEnv);
        //TODO 将评论表和字典表进行关联 --lookup join
        Table joinedTable = tableEnv.sqlQuery("SELECT \n" +
                "       id,\n" +
                "       user_id,\n" +
                "       sku_id,\n" +
                "       appraise,\n" +
                "       dic.info.dic_name appraise_name,\n" +
                "       common_text,\n" +
                "       ts\n" +
                "FROM common_info AS c\n" +
                "  JOIN base_dic FOR SYSTEM_TIME AS OF c.proc_time AS dic\n" +
                "    ON c.appraise = dic.dic_code");
        //joinedTable.execute().print();
        //TODO 将关联结果写到kafka主题中  --upsert kafka连接器
        //创建动态表和要写入的主题进行映射
        tableEnv.executeSql("CREATE TABLE "+Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO+" (\n" +
                "       id string,\n" +
                "       user_id string,\n" +
                "       sku_id string,\n" +
                "       appraise string,\n" +
                "       appraise_name string,\n" +
                "       common_text string,\n" +
                "       ts bigint,\n" +
                "       PRIMARY KEY (id) NOT ENFORCED\n" +
                ")" + SQLutil.getUpsatekafkaDDL(Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO));
        //写入
        joinedTable.executeInsert(Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO);
    }
}
