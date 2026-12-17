package io.github.zzr20.realtimewarehouse.common.bean;

import com.alibaba.fastjson2.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TableProcessDim {
    // 来源表名
    @JSONField(alternateNames = "source_table")
    String sourceTable;

    // 目标表名
    @JSONField(alternateNames = "sink_table")
    String sinkTable;

    // 输出字段
    @JSONField(alternateNames = "sink_columns")
    String sinkColumns;

    // 数据到 hbase 的列族
    @JSONField(alternateNames = "sink_family")
    String sinkFamily;

    // sink到 hbase 的时候的主键字段
    @JSONField(alternateNames = "sink_row_key")
    String sinkRowKey;

    // 配置表操作类型
    String op;

}
