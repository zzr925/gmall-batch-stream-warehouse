package io.github.zzr20.realtimewarehouse.publisher.service.iml;

import io.github.zzr20.realtimewarehouse.publisher.bean.KeywordStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.PageFunnelStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficTotals;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficUvCt;
import io.github.zzr20.realtimewarehouse.publisher.mapper.TrafficStatsMapper;
import io.github.zzr20.realtimewarehouse.publisher.service.TrafficStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class TrafficStatsServiceimpl implements TrafficStatsService {
    @Autowired
    private TrafficStatsMapper trafficStatsMapper;

    private int sanitizeLimit(Integer limit) {
        if (limit == null || limit < 1) {
            return 10;
        }
        return Math.min(limit, 100);
    }

    @Override
    public List<TrafficUvCt> getTrafficUvCtList(Integer date, Integer limit) {
        return trafficStatsMapper.selectChUvct(DateFormatUtil.toDateStr(date), sanitizeLimit(limit));
    }

    @Override
    public TrafficTotals getTrafficTotals(Integer date) {
        TrafficTotals totals = trafficStatsMapper.selectTrafficTotals(DateFormatUtil.toDateStr(date));
        return totals == null ? new TrafficTotals(0L, 0L, 0L) : totals;
    }

    @Override
    public List<KeywordStats> getKeywordStats(Integer date, Integer limit) {
        return trafficStatsMapper.selectKeywordStats(DateFormatUtil.toDateStr(date), sanitizeLimit(limit));
    }

    @Override
    public Long getKeywordTotal(Integer date) {
        Long total = trafficStatsMapper.selectKeywordTotal(DateFormatUtil.toDateStr(date));
        return total == null ? 0L : total;
    }

    @Override
    public PageFunnelStats getPageFunnel(Integer date) {
        PageFunnelStats stats = trafficStatsMapper.selectPageFunnel(DateFormatUtil.toDateStr(date));
        return stats == null ? new PageFunnelStats(0L, 0L) : stats;
    }
}
