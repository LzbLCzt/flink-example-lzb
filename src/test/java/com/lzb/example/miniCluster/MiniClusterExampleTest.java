package com.lzb.example.miniCluster;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.test.util.MiniClusterResourceConfiguration;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class MiniClusterExampleTest {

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
    public void testSimpleMapJob() throws Exception {
        // 通过MiniCluster创建StreamExecutionEnvironment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 配置并执行简单的转换作业
        env.fromElements("hello", "world", "flink", "mini", "cluster")
                .map((MapFunction<String, String>) String::toUpperCase)
                .print();

        env.execute("MiniCluster Simple Test");
    }
}