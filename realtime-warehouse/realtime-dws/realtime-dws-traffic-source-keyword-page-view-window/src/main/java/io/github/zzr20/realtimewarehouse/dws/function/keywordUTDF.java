package io.github.zzr20.realtimewarehouse.dws.function;

import io.github.zzr20.realtimewarehouse.dws.util.keywordUtil;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

@FunctionHint(output = @DataTypeHint("ROW<word STRING>"))
public class keywordUTDF extends TableFunction<Row> {
    public void eval(String text) {
        for (String keyword : keywordUtil.analysis(text)) {
            collect(Row.of(keyword));
        }
    }
}
