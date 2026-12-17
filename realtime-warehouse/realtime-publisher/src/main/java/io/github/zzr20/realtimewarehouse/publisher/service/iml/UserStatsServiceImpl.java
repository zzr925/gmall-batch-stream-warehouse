package io.github.zzr20.realtimewarehouse.publisher.service.iml;

import io.github.zzr20.realtimewarehouse.publisher.bean.UserLoginStats;
import io.github.zzr20.realtimewarehouse.publisher.mapper.UserStatsMapper;
import io.github.zzr20.realtimewarehouse.publisher.service.UserStatsService;
import io.github.zzr20.realtimewarehouse.publisher.util.DateFormatUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class UserStatsServiceImpl implements UserStatsService {
    @Autowired
    private UserStatsMapper userStatsMapper;

    @Override
    public UserLoginStats getUserLoginStats(Integer date) {
        UserLoginStats stats = userStatsMapper.selectUserLoginStats(DateFormatUtil.toDateStr(date));
        return stats == null ? new UserLoginStats(0L, 0L) : stats;
    }
}
