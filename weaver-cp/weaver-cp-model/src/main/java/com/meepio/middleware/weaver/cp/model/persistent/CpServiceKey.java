package com.meepio.middleware.weaver.cp.model.persistent;

import java.util.Objects;

/**
 * CP 侧服务键（命名空间 + 逻辑分组 + 服务名）。
 *
 * <p>为什么不复用 AP 的 {@code ServiceKey}：{@code weaver-cp-model} 不允许依赖 AP 模块，
 * 否则会形成 CP → AP 的反向依赖并破坏“CP 只被 AP 消费”的模块边界。因此 CP 侧单独定义
 * 可比较的服务键，接入适配层再显式转换，保证模块依赖方向单向。</p>
 *
 * <p>字段口径：</p>
 * <ul>
 *   <li>{@code namespace}：命名空间，必填非空（租户/环境隔离维度）；</li>
 *   <li>{@code group}：逻辑分组/别名，必填非空（默认分组也需显式传 {@code "default"}），
 *       空值或 null 一律拒绝，不做隐式默认分组回退；</li>
 *   <li>{@code serviceName}：服务名，必填非空。</li>
 * </ul>
 *
 * <p>cluster 不属于服务键：它是实例级属性（见 {@link PersistentInstanceSpec#cluster()}），
 * 同一服务下可包含多个 cluster 的持久实例。</p>
 *
 * <p>线程安全：不可变值对象，{@link #compareTo(CpServiceKey)} 提供确定性排序，
 * 用于投影缓存、序列化与摘要计算时得到稳定的遍历顺序。</p>
 */
public final class CpServiceKey implements Comparable<CpServiceKey> {
    /** 常用默认逻辑分组名；仅为调用方提供显式常量，不做缺省填充。 */
    public static final String DEFAULT_GROUP = "default";

    /** 命名空间，不能为空。 */
    private final String namespace;
    /** 逻辑分组/别名，必填非空。 */
    private final String group;
    /** 服务名，不能为空。 */
    private final String serviceName;

    private CpServiceKey(String namespace, String group, String serviceName) {
        this.namespace = requireNonEmpty(namespace, "namespace");
        this.serviceName = requireNonEmpty(serviceName, "serviceName");
        // group 必须显式携带；null/空串直接拒绝，不做默认分组回退。
        this.group = requireNonEmpty(group, "group");
    }

    /**
     * 构造三元组服务键。
     *
     * @param namespace   命名空间，非空
     * @param group       逻辑分组/别名，必填非空（默认分组也需显式传 {@code "default"}）
     * @param serviceName 服务名，非空
     * @return 不可变服务键
     */
    public static CpServiceKey of(String namespace, String group, String serviceName) {
        return new CpServiceKey(namespace, group, serviceName);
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

    /** 按 namespace → group → serviceName 字典序比较，保证所有 Map/Set 遍历顺序稳定。 */
    @Override
    public int compareTo(CpServiceKey other) {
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
        return namespace.equals(that.namespace) && group.equals(that.group)
                && serviceName.equals(that.serviceName);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(namespace, group, serviceName);
    }

    /** 可读文本形式：{@code namespace/group/serviceName}。 */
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
