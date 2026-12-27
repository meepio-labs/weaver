package com.meepio.middleware.weaver.ap.model.instance;

import java.util.Objects;

/**
 * 服务唯一标识 {@code (namespace, serviceName, cluster)}。
 *
 * <p>不可变值对象；同时是 AP 状态的分片键候选（{@code KeyedShardExecutor} 按它哈希分片），
 * 也是快照、订阅、推送的作用域单位。compareTo 按 namespace -> serviceName -> cluster 字典序，
 * 用于稳定序列化、集合排序与摘要计算。</p>
 */
public final class ServiceKey implements Comparable<ServiceKey> {
    /** 命名空间，非空。 */
    private final String namespace;
    /** 服务名，非空。 */
    private final String serviceName;
    /** 集群名，非空。 */
    private final String cluster;

    private ServiceKey(String namespace, String serviceName, String cluster) {
        // 三级标识全部必填，避免出现 "//" 之类的歧义 key。
        this.namespace = requireNonEmpty(namespace, "namespace");
        this.serviceName = requireNonEmpty(serviceName, "serviceName");
        this.cluster = requireNonEmpty(cluster, "cluster");
    }

    /**
     * 构造服务标识。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param cluster     集群名，非空
     * @return 不可变 ServiceKey
     */
    public static ServiceKey of(String namespace, String serviceName, String cluster) {
        return new ServiceKey(namespace, serviceName, cluster);
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** @return 集群名 */
    public String cluster() {
        return cluster;
    }

    /** 三级字典序比较，保证跨节点/跨进程排序一致。 */
    @Override
    public int compareTo(ServiceKey other) {
        int cmp = namespace.compareTo(other.namespace);
        if (cmp != 0) {
            return cmp;
        }
        cmp = serviceName.compareTo(other.serviceName);
        if (cmp != 0) {
            return cmp;
        }
        return cluster.compareTo(other.cluster);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ServiceKey)) {
            return false;
        }
        ServiceKey that = (ServiceKey) o;
        return namespace.equals(that.namespace) && serviceName.equals(that.serviceName)
                && cluster.equals(that.cluster);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, serviceName, cluster);
    }

    @Override
    public String toString() {
        return namespace + "/" + serviceName + "/" + cluster;
    }

    private static String requireNonEmpty(String value, String name) {
        // null 或空串均不合法；不做 trim，避免改变业务标识原值。
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }
}
