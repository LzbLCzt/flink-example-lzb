package com.lzb.example.function.processfunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class SimpleCountingProcessFunction extends KeyedProcessFunction<String, String, String> {

    private transient MapState<String, Integer> mapState;

    @Override
    public void open(Configuration parameters) throws Exception {
        MapStateDescriptor<String, Integer> descriptor =
                new MapStateDescriptor<>("mapState", String.class, Integer.class);
        mapState = getRuntimeContext().getMapState(descriptor);
    }

    /** 输入字符串，内部统计每个字符串出现次数，输出格式: "word:count" **/
    @Override
    public void processElement(String value,
                               Context ctx,
                               Collector<String> out) throws Exception {
        Integer count = mapState.get(value);
        if (count == null) {
            count = 0;
        }
        count++;
        mapState.put(value, count);
        out.collect(value + ":" + count);
    }
}