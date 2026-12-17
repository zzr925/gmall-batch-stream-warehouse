package io.github.zzr20.realtimewarehouse.ods;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.ods.app.OdsCdcToKafka;
import org.junit.Assert;
import org.junit.Test;

public class OdsCdcToKafkaTest {

    @Test
    public void testSnapshotReadMapsToBootstrapInsert() {
        String debezium = "{"
                + "\"before\":null,"
                + "\"after\":{\"id\":1,\"tm_name\":\"Redmi\"},"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"base_trademark\"},"
                + "\"op\":\"r\","
                + "\"ts_ms\":1795744800123"
                + "}";

        String maxwell = OdsCdcToKafka.toMaxwellJson(debezium);
        JSONObject obj = JSON.parseObject(maxwell);

        Assert.assertEquals("gmall", obj.getString("database"));
        Assert.assertEquals("base_trademark", obj.getString("table"));
        Assert.assertEquals("bootstrap-insert", obj.getString("type"));
        Assert.assertEquals(Long.valueOf(1795744800L), obj.getLong("ts"));
        Assert.assertEquals("Redmi", obj.getJSONObject("data").getString("tm_name"));
        Assert.assertFalse(obj.containsKey("old"));
    }

    @Test
    public void testInsertEvent() {
        String debezium = "{"
                + "\"before\":null,"
                + "\"after\":{\"id\":101,\"user_id\":10,\"sku_id\":20},"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"favor_info\"},"
                + "\"op\":\"c\","
                + "\"ts_ms\":1795744805000"
                + "}";

        JSONObject obj = JSON.parseObject(OdsCdcToKafka.toMaxwellJson(debezium));
        Assert.assertEquals("insert", obj.getString("type"));
        Assert.assertEquals(101, obj.getJSONObject("data").getIntValue("id"));
        Assert.assertFalse(obj.containsKey("old"));
    }

    @Test
    public void testUpdateEventIncludesChangedFieldsInOld() {
        String debezium = "{"
                + "\"before\":{\"id\":1001,\"order_status\":\"1001\",\"user_id\":88},"
                + "\"after\":{\"id\":1001,\"order_status\":\"1003\",\"user_id\":88},"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"order_info\"},"
                + "\"op\":\"u\","
                + "\"ts_ms\":1795744810999"
                + "}";

        JSONObject obj = JSON.parseObject(OdsCdcToKafka.toMaxwellJson(debezium));
        Assert.assertEquals("update", obj.getString("type"));
        Assert.assertEquals("1003", obj.getJSONObject("data").getString("order_status"));
        Assert.assertEquals("1001", obj.getJSONObject("old").getString("order_status"));
        Assert.assertFalse(obj.getJSONObject("old").containsKey("user_id"));
    }

    @Test
    public void testDeleteEventUsesBeforeAsData() {
        String debezium = "{"
                + "\"before\":{\"id\":55,\"sku_num\":2},"
                + "\"after\":null,"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"cart_info\"},"
                + "\"op\":\"d\","
                + "\"ts_ms\":1795744820000"
                + "}";

        JSONObject obj = JSON.parseObject(OdsCdcToKafka.toMaxwellJson(debezium));
        Assert.assertEquals("delete", obj.getString("type"));
        Assert.assertEquals(55, obj.getJSONObject("data").getIntValue("id"));
        Assert.assertFalse(obj.containsKey("old"));
    }

    @Test
    public void testIgnoreNullOrNonDmlEvents() {
        Assert.assertNull(OdsCdcToKafka.toMaxwellJson(null));
        Assert.assertNull(OdsCdcToKafka.toMaxwellJson("  "));
        Assert.assertNull(OdsCdcToKafka.toMaxwellJson("{\"source\":{\"db\":\"gmall\"},\"op\":\"d\"}"));
    }

    @Test
    public void testSchemaWrappedTemporalAndDecimalNormalization() {
        String debezium = "{"
                + "\"schema\":{"
                + "\"type\":\"struct\","
                + "\"fields\":["
                + "{\"field\":\"after\",\"type\":\"struct\",\"fields\":["
                + "{\"field\":\"id\",\"type\":\"int64\"},"
                + "{\"field\":\"birthday\",\"type\":\"int32\",\"name\":\"io.debezium.time.Date\"},"
                + "{\"field\":\"create_time\",\"type\":\"int64\",\"name\":\"io.debezium.time.Timestamp\"},"
                + "{\"field\":\"operate_time\",\"type\":\"string\",\"name\":\"io.debezium.time.ZonedTimestamp\"},"
                + "{\"field\":\"total_amount\",\"type\":\"string\"}"
                + "]}"
                + "]"
                + "},"
                + "\"payload\":{"
                + "\"before\":null,"
                + "\"after\":{"
                + "\"id\":1001,"
                + "\"birthday\":19844,"
                + "\"create_time\":1714566600000,"
                + "\"operate_time\":\"2024-05-01T04:30:00Z\","
                + "\"total_amount\":\"199.50\""
                + "},"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"order_info\"},"
                + "\"op\":\"c\","
                + "\"ts_ms\":1714566600999"
                + "}"
                + "}";

        JSONObject obj = JSON.parseObject(OdsCdcToKafka.toMaxwellJson(debezium));
        Assert.assertEquals("gmall", obj.getString("database"));
        Assert.assertEquals("order_info", obj.getString("table"));
        Assert.assertEquals("insert", obj.getString("type"));
        JSONObject data = obj.getJSONObject("data");
        Assert.assertEquals("2024-05-01", data.getString("birthday"));
        Assert.assertEquals("2024-05-01 12:30:00", data.getString("create_time"));
        Assert.assertEquals("2024-05-01 12:30:00", data.getString("operate_time"));
        Assert.assertEquals("199.50", data.getString("total_amount"));
    }

    @Test
    public void testSchemaWrappedUpdateComputesOldDiffAfterNormalization() {
        String debezium = "{"
                + "\"schema\":{"
                + "\"type\":\"struct\","
                + "\"fields\":["
                + "{\"field\":\"before\",\"type\":\"struct\",\"fields\":["
                + "{\"field\":\"id\",\"type\":\"int64\"},"
                + "{\"field\":\"operate_time\",\"type\":\"int64\",\"name\":\"io.debezium.time.Timestamp\"},"
                + "{\"field\":\"order_status\",\"type\":\"string\"}"
                + "]},"
                + "{\"field\":\"after\",\"type\":\"struct\",\"fields\":["
                + "{\"field\":\"id\",\"type\":\"int64\"},"
                + "{\"field\":\"operate_time\",\"type\":\"int64\",\"name\":\"io.debezium.time.Timestamp\"},"
                + "{\"field\":\"order_status\",\"type\":\"string\"}"
                + "]}"
                + "]"
                + "},"
                + "\"payload\":{"
                + "\"before\":{\"id\":1002,\"operate_time\":1714566600000,\"order_status\":\"1001\"},"
                + "\"after\":{\"id\":1002,\"operate_time\":1714570200000,\"order_status\":\"1001\"},"
                + "\"source\":{\"db\":\"gmall\",\"table\":\"order_info\"},"
                + "\"op\":\"u\","
                + "\"ts_ms\":1714570200123"
                + "}"
                + "}";

        JSONObject obj = JSON.parseObject(OdsCdcToKafka.toMaxwellJson(debezium));
        Assert.assertEquals("update", obj.getString("type"));
        Assert.assertEquals("2024-05-01 13:30:00", obj.getJSONObject("data").getString("operate_time"));
        Assert.assertEquals("2024-05-01 12:30:00", obj.getJSONObject("old").getString("operate_time"));
        Assert.assertFalse(obj.getJSONObject("old").containsKey("order_status"));
    }
}
