package io.github.zzr20.realtimewarehouse.common.util;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public class DateFormatUtil {
    public static final ZoneId SHANGHAI_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter dtf = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter dtfForPartition = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter dtfFull = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /**
     * 2023-07-05 01:01:01 转成 ms 值
     * @param dateTime
     * @return
     */
    public static Long dateTimeToTs(String dateTime) {
        LocalDateTime localDateTime = LocalDateTime.parse(dateTime, dtfFull);
        return localDateTime.atZone(SHANGHAI_ZONE).toInstant().toEpochMilli();
    }

    /**
     * 安全将 yyyy-MM-dd HH:mm:ss[.SSS] 字符串按 Asia/Shanghai 转为 ms，失败或为空返回 fallbackMs
     */
    public static Long safeDateTimeToTs(String dateTime, Long fallbackMs) {
        if (dateTime == null) {
            return fallbackMs;
        }
        String normalized = dateTime.trim();
        if (normalized.isEmpty()) {
            return fallbackMs;
        }
        int dotIdx = normalized.indexOf('.');
        if (dotIdx > 0) {
            normalized = normalized.substring(0, dotIdx);
        }
        try {
            return dateTimeToTs(normalized);
        } catch (DateTimeParseException e) {
            return fallbackMs;
        }
    }

    /**
     * 把毫秒值转成 年月日:  2023-07-05
     * @param ts
     * @return
     */
    public static String tsToDate(Long ts) {
        LocalDateTime localDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), SHANGHAI_ZONE);
        return dtf.format(localDateTime);
    }

    /**
     * 把毫秒值转成 年月日时分秒:  2023-07-05 01:01:01
     * @param ts
     * @return
     */
    public static String tsToDateTime(Long ts) {
        LocalDateTime localDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), SHANGHAI_ZONE);
        return dtfFull.format(localDateTime);
    }

    public static String tsToDateForPartition(long ts) {
        LocalDateTime localDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), SHANGHAI_ZONE);
        return dtfForPartition.format(localDateTime);
    }

    /**
     * 把 年月日转成 ts
     * @param date
     * @return
     */
    public static long dateToTs(String date) {
        return dateTimeToTs(date + " 00:00:00");
    }
}