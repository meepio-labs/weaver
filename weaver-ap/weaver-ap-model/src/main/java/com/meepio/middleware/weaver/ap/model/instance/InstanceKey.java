package com.meepio.middleware.weaver.ap.model.instance;

import java.util.Objects;

/**
 * 实例在服务内的自然唯一键 {@code (serviceKey, host, port)}。
 *
 * <p>同一端点重复注册视为同一实例（幂等/覆盖判定依据）；注册与注销都以此 key 定位。
 * 不可变值对象，可安全用于集合与映射。</p>
 */
public final class InstanceKey implements Comparable<InstanceKey> {
    /** 所属服务。 */
    private final ServiceKey serviceKey;
    /** 实例主机地址（IP 或域名）。 */
    private final String host;
    /** 实例端口，范围 1..65535。 */
    private final int port;

    private InstanceKey(ServiceKey serviceKey, String host, int port) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        // 构造即校验，非法端点不能进入实例表。
        if (host == null || host.isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.host = host;
        this.port = port;
    }

    /**
     * 构造实例键。
     *
     * @param serviceKey 所属服务，不能为空
     * @param host       主机，非空
     * @param port       端口，1..65535
     * @return 不可变 InstanceKey
     */
    public static InstanceKey of(ServiceKey serviceKey, String host, int port) {
        return new InstanceKey(serviceKey, host, port);
    }

    /** @return 所属服务 */
    public ServiceKey serviceKey() {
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

    /** 按 serviceKey -> host -> port 字典序比较。 */
    @Override
    public int compareTo(InstanceKey other) {
        int cmp = serviceKey.compareTo(other.serviceKey);
        if (cmp != 0) {
            return cmp;
        }
        cmp = host.compareTo(other.host);
        if (cmp != 0) {
            return cmp;
        }
        return Integer.compare(port, other.port);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof InstanceKey)) {
            return false;
        }
        InstanceKey that = (InstanceKey) o;
        return port == that.port && serviceKey.equals(that.serviceKey) && host.equals(that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(serviceKey, host, port);
    }

    @Override
    public String toString() {
        return serviceKey + "@" + host + ":" + port;
    }
}
