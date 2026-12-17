package io.github.zzr20.realtimewarehouse.publisher.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TradeProvinceOrderAmount {
    // 省份名称
    private String provinceName;
    // 下单金额
    private Double orderAmount;
}
