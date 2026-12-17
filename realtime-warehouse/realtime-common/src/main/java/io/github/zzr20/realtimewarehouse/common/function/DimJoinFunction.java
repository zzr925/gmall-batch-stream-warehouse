package io.github.zzr20.realtimewarehouse.common.function;

import com.alibaba.fastjson2.JSONObject;

public interface DimJoinFunction<T> {
        void addDims(T obj, JSONObject dimjsonObj) ;

        String getTableName() ;

        String getRowkey(T obj) ;
}
