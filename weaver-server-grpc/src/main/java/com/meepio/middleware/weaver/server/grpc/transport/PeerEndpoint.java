package com.meepio.middleware.weaver.server.grpc.transport;

import java.util.Objects;

/**
 * 对等节点网络端点（host + port），用于 gRPC 通道解析与诊断。
 * <p>
 * 不可变值对象，可安全跨线程共享。{@link #target()} 生成 gRPC {@code ManagedChannelBuilder}
 * 使用的 {@code host:port} 目标串；对于 IPv6 字面量地址由调用方保证已带方括号。
 */
public final class PeerEndpoint {
    /** 主机名或 IP 地址，不能为空。 */
    private final String host;
    /** gRPC 端口，合法范围 0~65535（0 仅用于占位或测试）。 */
    private final int port;

    /**
     * 构造不可变端点。
     *
     * @param host 主机名或 IP，不能为空
     * @param port 端口，0~65535
     */
    public PeerEndpoint(String host, int port) {
        if (host == null || host.trim().isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be between 0 and 65535");
        }
        this.host = host;
        this.port = port;
    }

    /** @return 主机名或 IP */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /**
     * @return gRPC 目标串：普通主机为 {@code host:port}；IPv6 字面量（含裸地址或已带方括号）
     *         规范化为 {@code [host]:port}，保证 {@code ManagedChannelBuilder} 正确解析
     */
    public String target() {
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            return "[" + host + "]:" + port;
        }
        return host + ":" + port;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PeerEndpoint)) {
            return false;
        }
        PeerEndpoint that = (PeerEndpoint) o;
        return port == that.port && host.equals(that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port);
    }

    @Override
    public String toString() {
        return target();
    }
}
