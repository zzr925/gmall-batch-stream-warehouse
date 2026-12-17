package io.github.zzr20.realtimewarehouse.publisher.controller;

import io.github.zzr20.realtimewarehouse.publisher.bean.DimOrderAmountStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.SkuOrderStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TradeProvinceOrderAmount;
import io.github.zzr20.realtimewarehouse.publisher.service.TradeStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
public class TradeStatsController {
    @Autowired
    private TradeStatsService tradeStatsService;

    @RequestMapping("/gmv")
    public Map<String, Object> getGMV(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        BigDecimal gmv = tradeStatsService.getGMV(resolvedDate);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", gmv);
        return resp;
    }

    @RequestMapping("/province")
    public Map<String, Object> getProvinceOrderAmount(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        List<TradeProvinceOrderAmount> provinceList = tradeStatsService.getProvinceOrderAmount(resolvedDate);

        List<Map<String, Object>> mapData = new ArrayList<>();
        for (TradeProvinceOrderAmount item : provinceList) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("name", item.getProvinceName());
            entry.put("value", item.getOrderAmount());
            mapData.add(entry);
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("mapData", mapData);
        data.put("valueName", "交易额");

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", data);
        return resp;
    }

    @RequestMapping("/cart-add")
    public Map<String, Object> getCartAddUu(@RequestParam(value = "date", defaultValue = "0") Integer date) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        Long cartAddUuCt = tradeStatsService.getCartAddUuCt(resolvedDate);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("cartAddUuCt", cartAddUuCt);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", data);
        return resp;
    }

    @RequestMapping("/sku-order")
    public Map<String, Object> getSkuOrderStats(
            @RequestParam(value = "date", defaultValue = "0") Integer date,
            @RequestParam(value = "limit", defaultValue = "10") Integer limit) {
        Integer resolvedDate = DateFormatUtil.resolveDate(date);
        List<SkuOrderStats> topSku = tradeStatsService.getTopSkuOrders(resolvedDate, limit);
        List<DimOrderAmountStats> byTrademark = tradeStatsService.getTrademarkOrderAmounts(resolvedDate, limit);
        List<DimOrderAmountStats> byCategory1 = tradeStatsService.getCategory1OrderAmounts(resolvedDate, limit);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topSku", topSku);
        data.put("byTrademark", byTrademark);
        data.put("byCategory1", byCategory1);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", 0);
        resp.put("data", data);
        return resp;
    }
}
