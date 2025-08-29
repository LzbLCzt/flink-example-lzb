package com.lzb.example.function.processfunction;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.test.util.MiniClusterResourceConfiguration;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.util.Collector;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class MapStateTest {

    // 1个 TaskManager，4 个槽位（slot）
    private static MiniClusterWithClientResource miniCluster;

    @BeforeClass
    public static void setup() throws Exception {
        Configuration config = new Configuration();
        // 这里可根据需要添加配置，比如内存限制等
        MiniClusterResourceConfiguration clusterConfig =
                new MiniClusterResourceConfiguration.Builder()
                        .setConfiguration(config)
                        .setNumberTaskManagers(1)
                        .setNumberSlotsPerTaskManager(4)
                        .build();
        miniCluster = new MiniClusterWithClientResource(clusterConfig);
        miniCluster.before();  // 启动MiniCluster
    }

    @AfterClass
    public static void tearDown() {
        if (miniCluster != null) {
            miniCluster.after();  // 关闭MiniCluster
        }
    }

    @Test
    public void testSimpleMapJobWithMapState() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStreamSource<String> source = env.fromElements("hello", "world", "flink", "mini", "cluster");

        SingleOutputStreamOperator<String> maps = source.map((MapFunction<String, String>) String::toUpperCase);
        maps.keyBy(value -> value.substring(0, 1))
                .process(new KeyedProcessFunction<String,String,String>(){

                    private transient MapState<String, Integer> mapState;

                    @Override
                    public void open(org.apache.flink.configuration.Configuration parameters) {
                        MapStateDescriptor<String, Integer> descriptor =
                                new MapStateDescriptor<>("counts", String.class, Integer.class);
                        mapState = getRuntimeContext().getMapState(descriptor);
                    }

                    @Override
                    public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
                        Integer count = mapState.get(value);
                        if (count == null) {
                            count = 0;
                        }
                        count++;
                        mapState.put(value, count);
                        out.collect(ctx.getCurrentKey() + " -> " + value + " : " + count);
                    }
                })
                .print();

        env.execute("MiniCluster MapState Test");
    }
}