package com.meepio.middleware.weaver.cp.model.persistent;

import java.util.Objects;

/**
 * CP 持久实例自然键：服务键 + 主机 + 端口。
 *
 * <p>持久实例与临时实例共享同一套“服务键 + 端点”业务语义，但持久实例的存在性、
 * 权重、元数据由 CP（Raft）权威管理，不随会话心跳变化。</p>
 *
 * <p>线程安全：不可变值对象，支持确定性排序。</p>
 */
public final class CpInstanceKey implements Comparable<CpInstanceKey> {
    /** 所属服务键，不能为空。 */
    private final CpServiceKey serviceKey;
    /** 主机地址（IP 或域名），不能为空。 */
    private final String host;
    /** 端口，范围 1..65535。 */
    private final int port;

    private CpInstanceKey(CpServiceKey serviceKey, String host, int port) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.host = Objects.requireNonNull(host, "host");
        if (host.isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.port = port;
    }

    /**
     * 构造实例键。
     *
     * @param serviceKey 服务键，不能为空
     * @param host       主机，非空
     * @param port       端口，1..65535
     * @return 新的不可变实例键
     */
    public static CpInstanceKey of(CpServiceKey serviceKey, String host, int port) {
        return new CpInstanceKey(serviceKey, host, port);
    }

    /** @return 所属服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 主机 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /** 先按服务键、再按 host、最后按 port 比较。 */
    @Override
    public int compareTo(CpInstanceKey other) {
        int c = serviceKey.compareTo(other.serviceKey);
        if (c != 0) {
            return c;
        }
        c = host.compareTo(other.host);
        if (c != 0) {
            return c;
        }
        return Integer.compare(port, other.port);
    }

    /** 基于服务键、主机、端口判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CpInstanceKey)) {
            return false;
        }
        CpInstanceKey that = (CpInstanceKey) o;
        return port == that.port && serviceKey.equals(that.serviceKey) && host.equals(that.host);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(serviceKey, host, port);
    }

    /** 可读文本形式：{@code serviceKey|host:port}。 */
    @Override
    public String toString() {
        return serviceKey + "|" + host + ":" + port;
    }
}
