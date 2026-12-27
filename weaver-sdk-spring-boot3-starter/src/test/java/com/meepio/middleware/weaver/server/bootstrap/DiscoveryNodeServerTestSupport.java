package com.meepio.middleware.weaver.server.bootstrap;

import io.grpc.ServerBuilder;

/**
 * Spring Boot 3 starter 测试专用桥接类：放在服务端组合根的包内，以便调用包可见的
 * {@link DiscoveryNodeServer#startOn(ServerBuilder)} 启动 in-process 测试服务。
 *
 * <p>仅用于测试，不改变生产 {@code start()} 的 Netty 监听路径。</p>
 */
public final class DiscoveryNodeServerTestSupport {
    private DiscoveryNodeServerTestSupport() {
    }

    /** 在调用方提供的 ServerBuilder 上启动同一套 Discovery Node 装配。 */
    public static void startOn(DiscoveryNodeServer server, ServerBuilder<?> builder) {
        server.startOn(builder);
    }
}
