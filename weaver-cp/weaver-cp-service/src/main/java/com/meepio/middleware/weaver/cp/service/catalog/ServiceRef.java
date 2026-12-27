package com.meepio.middleware.weaver.cp.service.catalog;

import java.util.Objects;

/**
 * 服务目录中的统一服务引用：{@code namespace + serviceName + cluster}。
 *
 * <p>为什么需要它：AP 侧 {@code ServiceKey} 要求 cluster 非空（默认 {@code "default"}），
 * CP 侧 {@code CpServiceKey} 用空串表示默认 cluster。两者在“服务目录”这个汇合点
 * 必须归一化为同一套标识，否则同一服务会被列举两次或版本无法合并。</p>
 *
 * <p>归一化规则：cluster 为 null 或空串时统一为 {@link #DEFAULT_CLUSTER} {@code "default"}。</p>
 *
 * <p>线程安全：不可变值对象；实现 {@link Comparable}，按 namespace → serviceName → cluster
 * 字典序比较，保证合并、排序、分页游标完全确定。</p>
 */
public final class ServiceRef implements Comparable<ServiceRef> {
    /** 默认集群名：AP 侧默认 cluster 即为该值，CP 侧空串在目录汇合点也归一化为该值。 */
    public static final String DEFAULT_CLUSTER = "default";

    /** 命名空间，非空。 */
    private final String namespace;
    /** 服务名，非空。 */
    private final String serviceName;
    /** 集群/分组，非空；null 或空串已归一化为 {@link #DEFAULT_CLUSTER}。 */
    private final String cluster;

    private ServiceRef(String namespace, String serviceName, String cluster) {
        if (namespace == null || namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        if (serviceName == null || serviceName.isEmpty()) {
            throw new IllegalArgumentException("serviceName must not be empty");
        }
        this.namespace = namespace;
        this.serviceName = serviceName;
        // 空 cluster 统一视为默认集群，避免 AP/CP 默认值口径不同导致重复条目。
        this.cluster = (cluster == null || cluster.isEmpty()) ? DEFAULT_CLUSTER : cluster;
    }

    /**
     * 构造服务引用。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param cluster     集群/分组，可为 null 或空串（归一化为 {@link #DEFAULT_CLUSTER}）
     * @return 不可变服务引用
     */
    public static ServiceRef of(String namespace, String serviceName, String cluster) {
        return new ServiceRef(namespace, serviceName, cluster);
    }

    /**
     * 构造默认集群下的服务引用。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @return 不可变服务引用
     */
    public static ServiceRef of(String namespace, String serviceName) {
        return new ServiceRef(namespace, serviceName, DEFAULT_CLUSTER);
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** @return 集群/分组（非空） */
    public String cluster() {
        return cluster;
    }

    /** 按 namespace → serviceName → cluster 字典序比较，确保目录输出与分页游标稳定。 */
    @Override
    public int compareTo(ServiceRef other) {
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
        if (!(o instanceof ServiceRef)) {
            return false;
        }
        ServiceRef that = (ServiceRef) o;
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
}
