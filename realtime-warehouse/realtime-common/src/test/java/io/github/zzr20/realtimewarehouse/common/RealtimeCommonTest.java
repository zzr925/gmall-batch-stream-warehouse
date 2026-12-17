package io.github.zzr20.realtimewarehouse.common;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TradeProvinceOrderBean;
import io.github.zzr20.realtimewarehouse.common.bean.TrafficPageViewBean;
import io.github.zzr20.realtimewarehouse.common.function.beantojsonStrFunction;
import io.github.zzr20.realtimewarehouse.common.util.JdbcUtil;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.Collections;

public class RealtimeCommonTest {

    @Test
    public void testBeanToJsonStrSnakeCaseAndIgnoredFields() throws Exception {
        TradeProvinceOrderBean bean = TradeProvinceOrderBean.builder()
                .stt("2026-11-27 10:00:00")
                .edt("2026-11-27 10:00:10")
                .curDate("2026-11-27")
                .provinceId("1")
                .provinceName("北京")
                .orderCount(3L)
                .orderAmount(new BigDecimal("199.50"))
                .ts(1795744800L)
                .orderIdSet(Collections.singleton("1001"))
                .build();

        String jsonStr = new beantojsonStrFunction<TradeProvinceOrderBean>().map(bean);
        JSONObject parsed = JSON.parseObject(jsonStr);

        Assert.assertEquals("2026-11-27", parsed.getString("cur_date"));
        Assert.assertEquals("1", parsed.getString("province_id"));
        Assert.assertEquals("北京", parsed.getString("province_name"));
        Assert.assertEquals(Long.valueOf(3L), parsed.getLong("order_count"));
        Assert.assertEquals(new BigDecimal("199.50"), parsed.getBigDecimal("order_amount"));
        Assert.assertFalse(parsed.containsKey("ts"));
        Assert.assertFalse(parsed.containsKey("order_id_set"));
        Assert.assertFalse(parsed.containsKey("orderIdSet"));
    }

    @Test
    public void testTrafficPageViewBeanSerialization() throws Exception {
        TrafficPageViewBean bean = new TrafficPageViewBean(
                "2026-11-27 10:00:00",
                "2026-11-27 10:00:10",
                "2026-11-27",
                "v2.1",
                "Appstore",
                "11",
                "1",
                5L,
                2L,
                8L,
                12000L,
                1795744800000L
        );

        String jsonStr = new beantojsonStrFunction<TrafficPageViewBean>().map(bean);
        JSONObject parsed = JSON.parseObject(jsonStr);

        Assert.assertEquals("2026-11-27", parsed.getString("cur_date"));
        Assert.assertEquals("1", parsed.getString("is_new"));
        Assert.assertEquals(Long.valueOf(5L), parsed.getLong("uv_ct"));
        Assert.assertEquals(Long.valueOf(12000L), parsed.getLong("dur_sum"));
        Assert.assertFalse(parsed.containsKey("ts"));
    }

    @Test
    public void testUnderlineToCamel() {
        Assert.assertEquals("sourceTable", JdbcUtil.underlineToCamel("source_table"));
        Assert.assertEquals("aAaaaAa", JdbcUtil.underlineToCamel("a_aaaa_aa"));
        Assert.assertEquals("skuName", JdbcUtil.underlineToCamel("SKU_NAME"));
        Assert.assertEquals("id", JdbcUtil.underlineToCamel("id"));
        Assert.assertEquals("", JdbcUtil.underlineToCamel(""));
        Assert.assertNull(JdbcUtil.underlineToCamel(null));
    }
}
