package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DiscoveryNodeServer} 主动健康探测装配与生命周期测试：
 * 配置关闭时不创建探测调度器；配置开启时随数据面启动并随 stop() 一起停止。
 */
class DiscoveryNodeServerProbeTest {

    /** 默认配置（探测关闭）不创建 ProbeScheduler。 */
    @Test
    void probeSchedulerIsNullWhenDisabled() {
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-probe-off")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, new ManualClock(1_000_000L));
        assertThat(server.probeScheduler()).isNull();
        assertThat(server.metrics()).isNotNull();
    }

    /** 探测开启时随服务端启动与停止，且节点级指标注册表可被外部访问。 */
    @Test
    void probeSchedulerStartsAndStopsWithServer() throws Exception {
        RegistryConfig probeConfig = RegistryConfig.builder()
                .probeEnabled(true)
                .probeIntervalMs(1_000L)
                .probeTimeoutMs(500L)
                .probeBackoffMaxMs(5_000L)
                .probeScanIntervalMs(100L)
                .build();
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-probe-on")
                .epoch(2L)
                .host("127.0.0.1")
                .port(0)
                .config(probeConfig)
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, new ManualClock(1_000_000L));
        assertThat(server.probeScheduler()).isNotNull();
        try {
            server.start();
            assertThat(server.probeScheduler().isStarted()).isTrue();
        } finally {
            server.stop();
        }
        assertThat(server.probeScheduler().isStarted()).isFalse();
    }
}
