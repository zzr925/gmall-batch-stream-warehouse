package io.github.zzr20.realtimewarehouse.publisher.controller;

import io.github.zzr20.realtimewarehouse.publisher.bean.PageFunnelStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficTotals;
import io.github.zzr20.realtimewarehouse.publisher.bean.UserLoginStats;
import io.github.zzr20.realtimewarehouse.publisher.service.TradeStatsService;
import io.github.zzr20.realtimewarehouse.publisher.service.TrafficStatsService;
import io.github.zzr20.realtimewarehouse.publisher.service.UserStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
public class OverviewController {
    @Autowired
    private TradeStatsService tradeStatsService;

    @Autowired
    private TrafficStatsService trafficStatsService;

    @Autowired
    private UserStatsService userStatsService;

    @RequestMapping("/overview")
    public Map<String, Object> getOverview(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);

        BigDecimal gmv = tradeStatsService.getGMV(resolvedDate);
        Long orderCount = tradeStatsService.getOrderCount(resolvedDate);
        BigDecimal skuOrderAmount = tradeStatsService.getSkuOrderAmount(resolvedDate);
        Long cartAddUuCt = tradeStatsService.getCartAddUuCt(resolvedDate);
        TrafficTotals trafficTotals = trafficStatsService.getTrafficTotals(resolvedDate);
        PageFunnelStats pageFunnel = trafficStatsService.getPageFunnel(resolvedDate);
        Long keywordTotal = trafficStatsService.getKeywordTotal(resolvedDate);
        UserLoginStats userLogin = userStatsService.getUserLoginStats(resolvedDate);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("date", String.valueOf(resolvedDate));
        data.put("gmv", gmv);
        data.put("orderCount", orderCount);
        data.put("skuOrderAmount", skuOrderAmount);
        data.put("cartAddUuCt", cartAddUuCt);
        data.put("pageUvTotal", trafficTotals.getPageUvTotal());
        data.put("pvTotal", trafficTotals.getPvTotal());
        data.put("svTotal", trafficTotals.getSvTotal());
        data.put("homeUvCt", pageFunnel.getHomeUvCt());
        data.put("goodDetailUvCt", pageFunnel.getGoodDetailUvCt());
        data.put("keywordTotal", keywordTotal);
        data.put("loginUuCt", userLogin.getUuCt());
        data.put("backUserCt", userLogin.getBackCt());

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", data);
        return resp;
    }
}
