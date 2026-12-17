package io.github.zzr20.realtimewarehouse.dwd.db.app;

import io.github.zzr20.realtimewarehouse.common.base.BaseSQLApp;
import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import io.github.zzr20.realtimewarehouse.common.util.SQLutil;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class DwdTradeCartAdd extends BaseSQLApp {

    public static void main(String[] args) throws Exception {
        new DwdTradeCartAdd().start(10013,4, Constant.TOPIC_DWD_TRADE_CART_ADD);
    }
    @Override
    public void handle(StreamTableEnvironment tableEnv) {
        //TODO 从kafka的topic_db主题中读取数据，创建动态表
        readOdsdb(tableEnv,Constant.TOPIC_DWD_TRADE_CART_ADD);
        //TODO 过滤出加购数据  --where table = 'cart_info'  type = 'insert' type = 'update'
        Table cartInfo = tableEnv.sqlQuery("select\n" +
                "\t`data`['id'] id,\n" +
                "\t`data`['user_id'] user_id,\n" +
                "\t`data`['sku_id'] sku_id,\n" +
                "\tif(type = 'insert',`data`['sku_num'],CAST((CAST(data['sku_num'] AS INT) - CAST(`old`['sku_num'] AS INT)) AS STRING)) sku_num,\n" +
                "\tCOALESCE(UNIX_TIMESTAMP(IF(type = 'insert', `data`['create_time'], `data`['operate_time'])), ts) AS ts\n" +
                "from topic_db\n" +
                "where `table` = 'cart_info'\n" +
                "and (\n" +
                "\ttype = 'insert'\n" +
                "\tor\n" +
                "\t(type = 'update' and `old`['sku_num'] is not null and (CAST(data['sku_num'] AS INT) > CAST(`old`['sku_num'] AS INT)))\n" +
                "\t)");
        //cartInfo.execute().print();

        //TODO 将数据写到kafka主题中
        //创建动态表和要写入的主题进行映射
        tableEnv.executeSql("create table "+Constant.TOPIC_DWD_TRADE_CART_ADD+" (\n" +
                "\tid string,\n" +
                "\tuser_id string,\n" +
                "\tsku_id string,\n" +
                "\tsku_num string,\n" +
                "\tts bigint,\n" +
                "\tPRIMARY KEY (id) NOT ENFORCED\n" +
                ")" + SQLutil.getUpsatekafkaDDL(Constant.TOPIC_DWD_TRADE_CART_ADD));
        //写入
        cartInfo.executeInsert(Constant.TOPIC_DWD_TRADE_CART_ADD);
    }
}
