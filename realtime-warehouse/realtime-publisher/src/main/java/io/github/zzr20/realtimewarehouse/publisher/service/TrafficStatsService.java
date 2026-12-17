package io.github.zzr20.realtimewarehouse.publisher.service;

import io.github.zzr20.realtimewarehouse.publisher.bean.KeywordStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.PageFunnelStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficTotals;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficUvCt;

import java.util.List;

public interface TrafficStatsService {
    List<TrafficUvCt> getTrafficUvCtList(Integer date, Integer limit);

    TrafficTotals getTrafficTotals(Integer date);

    List<KeywordStats> getKeywordStats(Integer date, Integer limit);

    Long getKeywordTotal(Integer date);

    PageFunnelStats getPageFunnel(Integer date);
}
