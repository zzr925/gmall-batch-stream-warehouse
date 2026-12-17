package io.github.zzr20.realtimewarehouse.publisher.controller;

import io.github.zzr20.realtimewarehouse.publisher.bean.UserLoginStats;
import io.github.zzr20.realtimewarehouse.publisher.service.UserStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
public class UserStatsController {
    @Autowired
    private UserStatsService userStatsService;

    @RequestMapping("/user-login")
    public Map<String, Object> getUserLogin(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        UserLoginStats stats = userStatsService.getUserLoginStats(resolvedDate);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", stats);
        return resp;
    }
}
