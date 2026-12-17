package io.github.zzr20.realtimewarehouse.publisher.mapper;

import io.github.zzr20.realtimewarehouse.publisher.bean.KeywordStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.PageFunnelStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficTotals;
import io.github.zzr20.realtimewarehouse.publisher.bean.TrafficUvCt;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

public interface TrafficStatsMapper {
    @Select("SELECT ch, COALESCE(SUM(uv_ct), 0) AS uv_ct " +
            "FROM dws_traffic_vc_ch_ar_is_new_page_view_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY ch " +
            "ORDER BY uv_ct DESC " +
            "LIMIT #{limit}")
    List<TrafficUvCt> selectChUvct(@Param("date") String date, @Param("limit") Integer limit);

    @Select("SELECT COALESCE(SUM(uv_ct), 0) AS page_uv_total, " +
            "COALESCE(SUM(pv_ct), 0) AS pv_total, " +
            "COALESCE(SUM(sv_ct), 0) AS sv_total " +
            "FROM dws_traffic_vc_ch_ar_is_new_page_view_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    TrafficTotals selectTrafficTotals(@Param("date") String date);

    @Select("SELECT keyword, COALESCE(SUM(keyword_count), 0) AS keyword_count " +
            "FROM dws_traffic_source_keyword_page_view_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY keyword " +
            "ORDER BY keyword_count DESC " +
            "LIMIT #{limit}")
    List<KeywordStats> selectKeywordStats(@Param("date") String date, @Param("limit") Integer limit);

    @Select("SELECT COALESCE(SUM(keyword_count), 0) AS keyword_total " +
            "FROM dws_traffic_source_keyword_page_view_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    Long selectKeywordTotal(@Param("date") String date);

    @Select("SELECT COALESCE(SUM(home_uv_ct), 0) AS home_uv_ct, " +
            "COALESCE(SUM(good_detail_uv_ct), 0) AS good_detail_uv_ct " +
            "FROM dws_traffic_home_detail_page_view_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    PageFunnelStats selectPageFunnel(@Param("date") String date);
}
