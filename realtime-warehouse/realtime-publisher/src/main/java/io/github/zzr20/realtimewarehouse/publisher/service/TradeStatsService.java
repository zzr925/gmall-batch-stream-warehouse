package io.github.zzr20.realtimewarehouse.publisher.service;

import io.github.zzr20.realtimewarehouse.publisher.bean.DimOrderAmountStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.SkuOrderStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TradeProvinceOrderAmount;

import java.math.BigDecimal;
import java.util.List;

// 交易域统计 service 接口
public interface TradeStatsService {
    BigDecimal getGMV(Integer date);

    Long getOrderCount(Integer date);

    List<TradeProvinceOrderAmount> getProvinceOrderAmount(Integer date);

    Long getCartAddUuCt(Integer date);

    BigDecimal getSkuOrderAmount(Integer date);

    List<SkuOrderStats> getTopSkuOrders(Integer date, Integer limit);

    List<DimOrderAmountStats> getTrademarkOrderAmounts(Integer date, Integer limit);

    List<DimOrderAmountStats> getCategory1OrderAmounts(Integer date, Integer limit);
}
