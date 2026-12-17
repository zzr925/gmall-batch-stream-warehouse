package io.github.zzr20.realtimewarehouse.publisher.service;

import io.github.zzr20.realtimewarehouse.publisher.bean.UserLoginStats;

public interface UserStatsService {
    UserLoginStats getUserLoginStats(Integer date);
}
