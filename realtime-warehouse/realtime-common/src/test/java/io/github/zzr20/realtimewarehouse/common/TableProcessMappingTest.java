package io.github.zzr20.realtimewarehouse.common;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDim;
import io.github.zzr20.realtimewarehouse.common.bean.TableProcessDwd;
import org.junit.Assert;
import org.junit.Test;

public class TableProcessMappingTest {
    @Test
    public void mapsCdcConfigColumns() {
        JSONObject event = JSON.parseObject("{\"after\":{\"source_table\":\"base_province\","
                + "\"sink_table\":\"dim_base_province\",\"sink_family\":\"info\","
                + "\"sink_columns\":\"id,name\",\"sink_row_key\":\"id\"},"
                + "\"before\":{\"source_table\":\"cart_info\",\"source_type\":\"insert\","
                + "\"sink_table\":\"dwd_cart\",\"sink_columns\":\"id\"}}");
        Assert.assertEquals(new TableProcessDim("base_province", "dim_base_province",
                "id,name", "info", "id", null), event.getObject("after", TableProcessDim.class));
        Assert.assertEquals(new TableProcessDwd("cart_info", "insert", "dwd_cart", "id", null),
                event.getObject("before", TableProcessDwd.class));
    }
}
