package com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServerTestSupport;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;

/**
 * Spring Boot 3 starter 测试夹具：启动真实 in-process Discovery Node 并暴露通道工厂，
 * 用于验证 Boot 3 自动装配、生命周期、自动注册与 Actuator 健康指示的端到端契约。
 */
public final class WeaverInProcessServer implements AutoCloseable {
    /** 真实 Discovery Node 实例。 */
    private final DiscoveryNodeServer server;
    /** 指向该 in-process 服务端的通道工厂。 */
    private final ChannelFactory channelFactory;

    /** 启动 in-process 服务端并构造通道工厂。 */
    public WeaverInProcessServer() {
        RegistryConfig config = RegistryConfig.builder()
                .heartbeatIntervalMs(200L)
                .sessionTtlMs(2_000L)
                .disconnectGraceMs(200L)
                .graceSweepIntervalMs(100L)
                .ttlScanIntervalMs(500L)
                .pushCoalesceWindowMs(20L)
                .pushFlushIntervalMs(10L)
                .build();
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-boot3-e2e")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(config)
                .build();
        this.server = new DiscoveryNodeServer(options);
        String serverName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(server, InProcessServerBuilder.forName(serverName));
        this.channelFactory = new ChannelFactory() {
            @Override
            public ManagedChannel create(String endpoint) {
                return InProcessChannelBuilder.forName(serverName).build();
            }
        };
    }

    /** @return 指向当前 in-process 服务端的通道工厂 */
    public ChannelFactory channelFactory() {
        return channelFactory;
    }

    /** 停止服务端，释放线程与 in-process 资源。 */
    @Override
    public void close() {
        server.stop();
    }
}
