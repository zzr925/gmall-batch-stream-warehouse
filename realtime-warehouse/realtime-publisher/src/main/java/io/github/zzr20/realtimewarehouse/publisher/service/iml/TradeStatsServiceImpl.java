package io.github.zzr20.realtimewarehouse.publisher.service.iml;

import io.github.zzr20.realtimewarehouse.publisher.bean.DimOrderAmountStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.SkuOrderStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TradeProvinceOrderAmount;
import io.github.zzr20.realtimewarehouse.publisher.mapper.TradeStatsMapper;
import io.github.zzr20.realtimewarehouse.publisher.service.TradeStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.List;

@Service
public class TradeStatsServiceImpl implements TradeStatsService {
    @Autowired
    private TradeStatsMapper tradeStatsMapper;

    private int sanitizeLimit(Integer limit) {
        if (limit == null || limit < 1) {
            return 10;
        }
        return Math.min(limit, 100);
    }

    @Override
    public BigDecimal getGMV(Integer date) {
        BigDecimal gmv = tradeStatsMapper.selectGMV(DateFormatUtil.toDateStr(date));
        return gmv == null ? BigDecimal.ZERO : gmv;
    }

    @Override
    public Long getOrderCount(Integer date) {
        Long count = tradeStatsMapper.selectOrderCount(DateFormatUtil.toDateStr(date));
        return count == null ? 0L : count;
    }

    @Override
    public List<TradeProvinceOrderAmount> getProvinceOrderAmount(Integer date) {
        return tradeStatsMapper.selectProvinceOrderAmount(DateFormatUtil.toDateStr(date));
    }

    @Override
    public Long getCartAddUuCt(Integer date) {
        Long ct = tradeStatsMapper.selectCartAddUuCt(DateFormatUtil.toDateStr(date));
        return ct == null ? 0L : ct;
    }

    @Override
    public BigDecimal getSkuOrderAmount(Integer date) {
        BigDecimal amount = tradeStatsMapper.selectSkuOrderAmount(DateFormatUtil.toDateStr(date));
        return amount == null ? BigDecimal.ZERO : amount;
    }

    @Override
    public List<SkuOrderStats> getTopSkuOrders(Integer date, Integer limit) {
        return tradeStatsMapper.selectTopSkuOrders(DateFormatUtil.toDateStr(date), sanitizeLimit(limit));
    }

    @Override
    public List<DimOrderAmountStats> getTrademarkOrderAmounts(Integer date, Integer limit) {
        return tradeStatsMapper.selectTrademarkOrderAmounts(DateFormatUtil.toDateStr(date), sanitizeLimit(limit));
    }

    @Override
    public List<DimOrderAmountStats> getCategory1OrderAmounts(Integer date, Integer limit) {
        return tradeStatsMapper.selectCategory1OrderAmounts(DateFormatUtil.toDateStr(date), sanitizeLimit(limit));
    }
}
