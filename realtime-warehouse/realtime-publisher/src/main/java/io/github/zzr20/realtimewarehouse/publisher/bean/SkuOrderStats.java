package io.github.zzr20.realtimewarehouse.publisher.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SkuOrderStats {
    private String skuId;
    private String skuName;
    private String trademarkName;
    private String category1Name;
    private BigDecimal originalAmount;
    private BigDecimal activityReduceAmount;
    private BigDecimal couponReduceAmount;
    private BigDecimal orderAmount;
}
