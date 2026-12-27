package com.meepio.middleware.weaver.sdk.spring.support;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServerTestSupport;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;

/**
 * Spring 接入测试夹具：启动一套真实 in-process Discovery Node，并暴露指向它的
 * {@link ChannelFactory}，用于验证 Spring 装配、生命周期与自动注册的端到端链路。
 *
 * <p>使用较短的时间参数（心跳 200ms、TTL 2s、合并窗口 20ms）缩短测试等待，
 * 所有等待均基于客户端 {@code start()} 的同步会话建立语义，不依赖 sleep。</p>
 */
public final class WeaverInProcessServer implements AutoCloseable {
    /** 真实 Discovery Node 实例（真实 AP 引擎 + gRPC 服务）。 */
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
                .nodeId("node-spring-e2e")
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
