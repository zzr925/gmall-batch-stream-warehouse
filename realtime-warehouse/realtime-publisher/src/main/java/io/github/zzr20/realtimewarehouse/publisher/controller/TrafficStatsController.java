package io.github.zzr20.realtimewarehouse.publisher.controller;

import io.github.zzr20.realtimewarehouse.publisher.bean.KeywordStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.PageFunnelStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficUvCt;
import io.github.zzr20.realtimewarehouse.publisher.service.TrafficStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
public class TrafficStatsController {
    @Autowired
    private TrafficStatsService trafficStatsService;

    @RequestMapping("/ch")
    public Map<String, Object> getChUvct(
            @RequestParam(value = "date", defaultValue = "0") Integer date,
            @RequestParam(value = "limit", defaultValue = "10") Integer limit) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        List<TrafficUvCt> trafficUvCtList = trafficStatsService.getTrafficUvCtList(resolvedDate, limit);

        List<String> chList = new ArrayList<>();
        List<Integer> uvCtList = new ArrayList<>();
        for (TrafficUvCt trafficUvCt : trafficUvCtList) {
            chList.add(trafficUvCt.getCh());
            uvCtList.add(trafficUvCt.getUvCt());
        }

        Map<String, Object> seriesItem = new LinkedHashMap<>();
        seriesItem.put("name", "渠道");
        seriesItem.put("data", uvCtList);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("categories", chList);
        data.put("series", Collections.singletonList(seriesItem));

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", data);
        return resp;
    }

    @RequestMapping("/keyword")
    public Map<String, Object> getKeywordStats(
            @RequestParam(value = "date", defaultValue = "0") Integer date,
            @RequestParam(value = "limit", defaultValue = "10") Integer limit) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        List<KeywordStats> keywords = trafficStatsService.getKeywordStats(resolvedDate, limit);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", keywords);
        return resp;
    }

    @RequestMapping("/page-funnel")
    public Map<String, Object> getPageFunnel(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        PageFunnelStats funnel = trafficStatsService.getPageFunnel(resolvedDate);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", funnel);
        return resp;
    }
}
