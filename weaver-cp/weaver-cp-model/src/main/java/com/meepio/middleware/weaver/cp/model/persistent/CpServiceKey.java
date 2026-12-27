package com.meepio.middleware.weaver.cp.model.persistent;

import java.util.Objects;

/**
 * CP 侧服务键（命名空间 + 服务名 + 分组/集群）。
 *
 * <p>为什么不复用 AP 的 {@code ServiceKey}：{@code weaver-cp-model} 不允许依赖 AP 模块，
 * 否则会形成 CP → AP 的反向依赖并破坏“CP 只被 AP 消费”的模块边界。因此 CP 侧单独定义
 * 可比较的服务键，接入适配层再显式转换，保证模块依赖方向单向。</p>
 *
 * <p>线程安全：不可变值对象，{@link #compareTo(CpServiceKey)} 提供确定性排序，
 * 用于投影缓存、序列化与摘要计算时得到稳定的遍历顺序。</p>
 */
public final class CpServiceKey implements Comparable<CpServiceKey> {
    /** 命名空间，不能为空。 */
    private final String namespace;
    /** 服务名，不能为空。 */
    private final String serviceName;
    /** 分组/集群标识，允许为空串；空串表示默认分组。 */
    private final String cluster;

    private CpServiceKey(String namespace, String serviceName, String cluster) {
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        this.serviceName = Objects.requireNonNull(serviceName, "serviceName");
        if (namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        if (serviceName.isEmpty()) {
            throw new IllegalArgumentException("serviceName must not be empty");
        }
        // cluster 视为可选分组：null 归一化为空串，避免上层到处判空。
        this.cluster = cluster == null ? "" : cluster;
    }

    /**
     * 构造服务键。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param cluster     分组/集群，可为 null（归一化为空串）
     * @return 新的不可变服务键
     */
    public static CpServiceKey of(String namespace, String serviceName, String cluster) {
        return new CpServiceKey(namespace, serviceName, cluster);
    }

    /**
     * 构造默认分组（cluster 为空）的服务键。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @return 新的不可变服务键
     */
    public static CpServiceKey of(String namespace, String serviceName) {
        return new CpServiceKey(namespace, serviceName, "");
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** @return 分组/集群，可能为空串 */
    public String cluster() {
        return cluster;
    }

    /**
     * 按 namespace → serviceName → cluster 字典序比较，保证所有 Map/Set 遍历顺序稳定。
     */
    @Override
    public int compareTo(CpServiceKey other) {
        int c = namespace.compareTo(other.namespace);
        if (c != 0) {
            return c;
        }
        c = serviceName.compareTo(other.serviceName);
        if (c != 0) {
            return c;
        }
        return cluster.compareTo(other.cluster);
    }

    /** 基于三个业务字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CpServiceKey)) {
            return false;
        }
        CpServiceKey that = (CpServiceKey) o;
        return namespace.equals(that.namespace) && serviceName.equals(that.serviceName)
                && cluster.equals(that.cluster);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(namespace, serviceName, cluster);
    }

    /** 可读文本形式：{@code namespace/serviceName} 或 {@code namespace/serviceName@cluster}。 */
    @Override
    public String toString() {
        return cluster.isEmpty() ? namespace + "/" + serviceName : namespace + "/" + serviceName + "@" + cluster;
    }
}
