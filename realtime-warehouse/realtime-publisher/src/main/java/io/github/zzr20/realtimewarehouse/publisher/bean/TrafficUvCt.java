package io.github.zzr20.realtimewarehouse.publisher.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TrafficUvCt {
    // 渠道
    private String ch;
    // 独立访客数
    private Integer uvCt;
}
