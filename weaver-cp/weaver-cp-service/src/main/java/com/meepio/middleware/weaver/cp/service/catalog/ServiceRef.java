package com.meepio.middleware.weaver.cp.service.catalog;

import java.util.Objects;

/**
 * 服务目录中的统一服务引用：{@code namespace + group + serviceName}。
 *
 * <p>AP 侧 {@code ServiceKey} 与 CP 侧 {@code CpServiceKey} 都采用同一套三元组口径，
 * 服务目录在汇合点直接按三元组求并集与合并版本，不再需要 cluster 归一化。</p>
 *
 * <p>线程安全：不可变值对象；实现 {@link Comparable}，按 namespace → group → serviceName
 * 字典序比较，保证合并、排序、分页游标完全确定。</p>
 */
public final class ServiceRef implements Comparable<ServiceRef> {
    /** 常用默认逻辑分组名；仅为调用方提供显式常量，不做缺省填充。 */
    public static final String DEFAULT_GROUP = "default";

    /** 命名空间，非空。 */
    private final String namespace;
    /** 逻辑分组/别名，必填非空。 */
    private final String group;
    /** 服务名，非空。 */
    private final String serviceName;

    private ServiceRef(String namespace, String group, String serviceName) {
        this.namespace = requireNonEmpty(namespace, "namespace");
        this.serviceName = requireNonEmpty(serviceName, "serviceName");
        this.group = requireNonEmpty(group, "group");
    }

    /**
     * 构造三元组服务引用。
     *
     * @param namespace   命名空间，非空
     * @param group       逻辑分组/别名，必填非空（默认分组也需显式传 {@code "default"}）
     * @param serviceName 服务名，非空
     * @return 不可变服务引用
     */
    public static ServiceRef of(String namespace, String group, String serviceName) {
        return new ServiceRef(namespace, group, serviceName);
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 逻辑分组/别名（非空） */
    public String group() {
        return group;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** 按 namespace → group → serviceName 字典序比较，确保目录输出与分页游标稳定。 */
    @Override
    public int compareTo(ServiceRef other) {
        int cmp = namespace.compareTo(other.namespace);
        if (cmp != 0) {
            return cmp;
        }
        cmp = group.compareTo(other.group);
        if (cmp != 0) {
            return cmp;
        }
        return serviceName.compareTo(other.serviceName);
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
        return namespace.equals(that.namespace) && group.equals(that.group)
                && serviceName.equals(that.serviceName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, group, serviceName);
    }

    @Override
    public String toString() {
        return namespace + "/" + group + "/" + serviceName;
    }

    private static String requireNonEmpty(String value, String name) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }
}
