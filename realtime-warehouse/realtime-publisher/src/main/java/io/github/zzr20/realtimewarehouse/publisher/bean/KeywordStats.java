package io.github.zzr20.realtimewarehouse.publisher.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class KeywordStats {
    private String keyword;
    private Long keywordCount;
}
