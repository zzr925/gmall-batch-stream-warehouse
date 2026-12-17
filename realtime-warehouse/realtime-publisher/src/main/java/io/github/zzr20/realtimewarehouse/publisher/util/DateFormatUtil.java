package io.github.zzr20.realtimewarehouse.publisher.util;

import org.apache.commons.lang3.time.DateFormatUtils;

import java.util.Date;

public class DateFormatUtil {
    public static Integer getnow() {
        String yyyyMMdd = DateFormatUtils.format(new Date(), "yyyyMMdd");
        return Integer.valueOf(yyyyMMdd);
    }

    public static Integer resolveDate(Integer date) {
        if (date == null || date <= 0) {
            return getnow();
        }
        return date;
    }

    public static String toDateStr(Integer date) {
        return String.valueOf(resolveDate(date));
    }
}
