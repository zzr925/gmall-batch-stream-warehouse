package io.github.zzr20.realtimewarehouse.publisher.mapper;

import io.github.zzr20.realtimewarehouse.publisher.bean.DimOrderAmountStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.SkuOrderStats;
import io.github.zzr20.realtimewarehouse.publisher.bean.TradeProvinceOrderAmount;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.math.BigDecimal;
import java.util.List;

// 交易域统计 mapper 接口
public interface TradeStatsMapper {
    @Select("SELECT COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_province_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    BigDecimal selectGMV(@Param("date") String date);

    @Select("SELECT COALESCE(SUM(order_count), 0) AS order_count " +
            "FROM dws_trade_province_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    Long selectOrderCount(@Param("date") String date);

    @Select("SELECT TRIM(province_name) AS province_name, COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_province_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY TRIM(province_name) " +
            "ORDER BY order_amount DESC")
    List<TradeProvinceOrderAmount> selectProvinceOrderAmount(@Param("date") String date);

    @Select("SELECT COALESCE(SUM(cart_add_uu_ct), 0) AS cart_add_uu_ct " +
            "FROM dws_trade_cart_add_uu_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    Long selectCartAddUuCt(@Param("date") String date);

    @Select("SELECT COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_sku_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    BigDecimal selectSkuOrderAmount(@Param("date") String date);

    @Select("SELECT CAST(sku_id AS CHAR) AS sku_id, " +
            "TRIM(sku_name) AS sku_name, " +
            "TRIM(trademark_name) AS trademark_name, " +
            "TRIM(category1_name) AS category1_name, " +
            "COALESCE(SUM(original_amount), 0) AS original_amount, " +
            "COALESCE(SUM(activity_reduce_amount), 0) AS activity_reduce_amount, " +
            "COALESCE(SUM(coupon_reduce_amount), 0) AS coupon_reduce_amount, " +
            "COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_sku_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY sku_id, TRIM(sku_name), TRIM(trademark_name), TRIM(category1_name) " +
            "ORDER BY order_amount DESC " +
            "LIMIT #{limit}")
    List<SkuOrderStats> selectTopSkuOrders(@Param("date") String date, @Param("limit") Integer limit);

    @Select("SELECT CAST(trademark_id AS CHAR) AS id, " +
            "TRIM(trademark_name) AS name, " +
            "COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_sku_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY trademark_id, TRIM(trademark_name) " +
            "ORDER BY order_amount DESC " +
            "LIMIT #{limit}")
    List<DimOrderAmountStats> selectTrademarkOrderAmounts(@Param("date") String date, @Param("limit") Integer limit);

    @Select("SELECT CAST(category1_id AS CHAR) AS id, " +
            "TRIM(category1_name) AS name, " +
            "COALESCE(SUM(order_amount), 0) AS order_amount " +
            "FROM dws_trade_sku_order_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d') " +
            "GROUP BY category1_id, TRIM(category1_name) " +
            "ORDER BY order_amount DESC " +
            "LIMIT #{limit}")
    List<DimOrderAmountStats> selectCategory1OrderAmounts(@Param("date") String date, @Param("limit") Integer limit);
}
