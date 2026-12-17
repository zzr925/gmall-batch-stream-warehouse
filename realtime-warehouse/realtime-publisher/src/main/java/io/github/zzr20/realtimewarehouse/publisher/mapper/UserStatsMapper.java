package io.github.zzr20.realtimewarehouse.publisher.mapper;

import io.github.zzr20.realtimewarehouse.publisher.bean.UserLoginStats;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

public interface UserStatsMapper {
    @Select("SELECT COALESCE(SUM(uu_ct), 0) AS uu_ct, " +
            "COALESCE(SUM(back_ct), 0) AS back_ct " +
            "FROM dws_user_user_login_window " +
            "WHERE cur_date = STR_TO_DATE(#{date}, '%Y%m%d')")
    UserLoginStats selectUserLoginStats(@Param("date") String date);
}
