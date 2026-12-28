package com.meepio.middleware.weaver.ap.model.instance;

import java.util.Objects;

/**
 * 服务唯一标识 {@code (namespace, group, serviceName)}。
 *
 * <p>不可变值对象；同时是 AP 状态的分片键候选（{@code KeyedShardExecutor} 按它哈希分片），
 * 也是快照、订阅、推送的作用域单位。compareTo 按 namespace -> group -> serviceName
 * 字典序，用于稳定序列化、集合排序与摘要计算。</p>
 *
 * <p>group 是必填的逻辑分组/别名维度（值为 {@code "default"} 也需显式携带）：空值或 null 一律拒绝，
 * 不做隐式默认分组回退；不同 group 之间完全隔离。namespace 用于租户/环境等强隔离维度。</p>
 *
 * <p>cluster 不属于服务键：它是实例级属性（用于机房/泳道等实例分组与可选过滤），
 * 同一服务下可以同时存在多个 cluster 的实例。</p>
 */
public final class ServiceKey implements Comparable<ServiceKey> {
    /** 常用默认逻辑分组名；仅为调用方提供显式常量，不做缺省填充。 */
    public static final String DEFAULT_GROUP = "default";

    /** 命名空间，非空。 */
    private final String namespace;
    /** 逻辑分组/别名，必填非空。 */
    private final String group;
    /** 服务名，非空。 */
    private final String serviceName;

    private ServiceKey(String namespace, String group, String serviceName) {
        // 三个标识全部必填，避免歧义 key；group 不做缺省填充（必须显式携带）。
        this.namespace = requireNonEmpty(namespace, "namespace");
        this.group = requireNonEmpty(group, "group");
        this.serviceName = requireNonEmpty(serviceName, "serviceName");
    }

    /**
     * 构造三元组服务标识。
     *
     * @param namespace   命名空间，非空
     * @param group       逻辑分组/别名，必填非空（默认分组也需显式传 {@code "default"}）
     * @param serviceName 服务名，非空
     * @return 不可变 ServiceKey
     */
    public static ServiceKey of(String namespace, String group, String serviceName) {
        return new ServiceKey(namespace, group, serviceName);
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

    /** 三元组字典序比较，保证跨节点/跨进程排序一致。 */
    @Override
    public int compareTo(ServiceKey other) {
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
        if (!(o instanceof ServiceKey)) {
            return false;
        }
        ServiceKey that = (ServiceKey) o;
        return namespace.equals(that.namespace) && group.equals(that.group)
                && serviceName.equals(that.serviceName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, group, serviceName);
    }

    /** 可读文本形式：{@code namespace/group/serviceName}，唯一且稳定。 */
    @Override
    public String toString() {
        return namespace + "/" + group + "/" + serviceName;
    }

    private static String requireNonEmpty(String value, String name) {
        // null 或空串均不合法；不做 trim，避免改变业务标识原值。
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }
}
