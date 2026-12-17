package io.github.zzr20.realtimewarehouse.publisher.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class DimOrderAmountStats {
    private String id;
    private String name;
    private BigDecimal orderAmount;
}
