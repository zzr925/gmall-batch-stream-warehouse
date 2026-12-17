package io.github.zzr20.realtimewarehouse.common.function;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.PropertyNamingStrategy;
import com.alibaba.fastjson2.filter.NameFilter;
import org.apache.flink.api.common.functions.MapFunction;

//将流中对象转换json格式字符串
public class beantojsonStrFunction<T> implements MapFunction<T, String> {
    @Override
    public String map(T bean) throws Exception {
        return JSON.toJSONString(bean, NameFilter.of(PropertyNamingStrategy.SnakeCase));
    }
}

