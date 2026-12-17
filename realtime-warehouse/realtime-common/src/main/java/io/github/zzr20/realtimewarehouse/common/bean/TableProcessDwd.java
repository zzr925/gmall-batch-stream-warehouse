package io.github.zzr20.realtimewarehouse.common.bean;

import com.alibaba.fastjson2.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TableProcessDwd {
    // 来源表名
    @JSONField(alternateNames = "source_table")
    String sourceTable;

    // 来源类型
    @JSONField(alternateNames = "source_type")
    String sourceType;

    // 目标表名
    @JSONField(alternateNames = "sink_table")
    String sinkTable;

    // 输出字段
    @JSONField(alternateNames = "sink_columns")
    String sinkColumns;

    // 配置表操作类型
    String op;
}
