package io.github.zzr20.realtimewarehouse.common.util;

import io.github.zzr20.realtimewarehouse.common.constant.Constant;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

public class ConfigAndUtilTest {

    @After
    public void cleanupSystemProperties() {
        System.clearProperty("flink.parallelism");
        System.clearProperty("kafka.startup.mode");
        System.clearProperty("kafka.startup.timestamp");
        System.clearProperty("realtime.kafka.enable-eos");
        System.clearProperty("dws.out-of-order.seconds");
    }

    @Test
    public void dwsWatermarksDefaultToLiveMode() {
        Assert.assertEquals(5, Constant.dwsOutOfOrderSeconds());
        System.setProperty("dws.out-of-order.seconds", "3600");
        Assert.assertEquals(3600, Constant.dwsOutOfOrderSeconds());
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectInvalidDwsWatermarks() {
        System.setProperty("dws.out-of-order.seconds", "-1");
        Constant.dwsOutOfOrderSeconds();
    }

    @Test
    public void testDateFormatUtilShanghaiAndSafeParse() {
        long expected = 1795840200000L; // 2026-11-28 12:30:00 Asia/Shanghai
        Assert.assertEquals("2026-11-28", DateFormatUtil.tsToDate(expected));
        Assert.assertEquals("2026-11-28 12:30:00", DateFormatUtil.tsToDateTime(expected));
        Assert.assertEquals("20261128", DateFormatUtil.tsToDateForPartition(expected));
        Assert.assertEquals(Long.valueOf(expected), DateFormatUtil.dateTimeToTs("2026-11-28 12:30:00"));
        Assert.assertEquals(Long.valueOf(expected), DateFormatUtil.safeDateTimeToTs("2026-11-28 12:30:00.789", -1L));
        Assert.assertEquals(Long.valueOf(12345L), DateFormatUtil.safeDateTimeToTs(null, 12345L));
        Assert.assertEquals(Long.valueOf(12345L), DateFormatUtil.safeDateTimeToTs("  ", 12345L));
        Assert.assertEquals(Long.valueOf(12345L), DateFormatUtil.safeDateTimeToTs("not-a-timestamp", 12345L));
    }

    @Test
    public void testSqlUtilStartupModesAndIsolationLevel() {
        String defaultDdl = SQLutil.getkafkaDDL("topic_db", "g1");
        Assert.assertTrue(defaultDdl.contains("'scan.startup.mode' = 'latest-offset'"));
        Assert.assertTrue(defaultDdl.contains("'properties.isolation.level' = 'read_committed'"));

        System.setProperty("kafka.startup.mode", "earliest");
        String earliestDdl = SQLutil.getkafkaDDL("topic_db", "g1");
        Assert.assertTrue(earliestDdl.contains("'scan.startup.mode' = 'earliest-offset'"));

        System.setProperty("kafka.startup.mode", "group-offsets");
        String groupOffsetsDdl = SQLutil.getkafkaDDL("topic_db", "g1");
        Assert.assertTrue(groupOffsetsDdl.contains("'scan.startup.mode' = 'group-offsets'"));

        System.setProperty("kafka.startup.mode", "timestamp");
        System.setProperty("kafka.startup.timestamp", "1795840200000");
        String tsDdl = SQLutil.getkafkaDDL("topic_db", "g1");
        Assert.assertTrue(tsDdl.contains("'scan.startup.mode' = 'timestamp'"));
        Assert.assertTrue(tsDdl.contains("'scan.startup.timestamp-millis' = '1795840200000'"));

        System.setProperty("realtime.kafka.enable-eos", "false");
        String nonEosDdl = SQLutil.getkafkaDDL("topic_db", "g1");
        Assert.assertFalse(nonEosDdl.contains("read_committed"));
    }

    @Test
    public void testParallelismOverrideResolution() {
        Assert.assertNull(Constant.resolveParallelismOverride());
        System.setProperty("flink.parallelism", "1");
        Assert.assertEquals(Integer.valueOf(1), Constant.resolveParallelismOverride());
        System.setProperty("flink.parallelism", "0");
        Assert.assertNull(Constant.resolveParallelismOverride());
    }

    @Test
    public void testSinkBuildersConstructCleanly() {
        Assert.assertNotNull(FlinkSinkUtil.getDorisSink("dws_test_table"));
        Assert.assertNotNull(FlinkSinkUtil.getkafkaSink("topic_test"));
        Assert.assertNotNull(FlinkSinkUtil.getkafkaSink("topic_test", "tx_test"));
        Assert.assertNotNull(FlinkSinkUtil.getkafkaSink());
        Assert.assertNotNull(FlinkSinkUtil.getBaseDbKafkaSink("dwd_base_db"));

        System.setProperty("realtime.kafka.enable-eos", "false");
        Assert.assertNotNull(FlinkSinkUtil.getkafkaSink("topic_test", "tx_test"));
        Assert.assertNotNull(FlinkSinkUtil.getBaseDbKafkaSink("dwd_base_db"));
    }
}
