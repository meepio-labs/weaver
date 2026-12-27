package com.meepio.middleware.weaver.cp.model.policy;

import java.util.Objects;

/**
 * CP 命名空间配置（命名空间创建、描述、启停）。
 *
 * <p>命名空间是最顶层隔离边界：服务名、策略、配额、ACL 都挂在命名空间下。
 * 写路径走 Raft；删除命名空间属于高危操作，必须在 Leader 侧做权威二次校验。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class NamespaceConfig {
    /** 命名空间名称，非空。 */
    private final String namespace;
    /** 描述信息，空值归一化为空串。 */
    private final String description;
    /** 是否启用；禁用后新注册/查询应被策略拒绝（由调用方执行）。 */
    private final boolean enabled;
    /** 最后更新时间（毫秒），来自命令 proposedAtMs。 */
    private final long updatedAtMs;

    private NamespaceConfig(String namespace, String description, boolean enabled, long updatedAtMs) {
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        if (namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        this.description = description == null ? "" : description;
        this.enabled = enabled;
        this.updatedAtMs = updatedAtMs;
    }

    /**
     * 构造命名空间配置。
     *
     * @param namespace   命名空间名称，非空
     * @param description 描述，可为 null
     * @param enabled     是否启用
     * @param updatedAtMs 更新时间（命令 proposedAtMs）
     * @return 不可变配置
     */
    public static NamespaceConfig of(String namespace, String description, boolean enabled, long updatedAtMs) {
        return new NamespaceConfig(namespace, description, enabled, updatedAtMs);
    }

    /** @return 命名空间名称 */
    public String namespace() {
        return namespace;
    }

    /** @return 描述 */
    public String description() {
        return description;
    }

    /** @return 是否启用 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 更新时间（毫秒） */
    public long updatedAtMs() {
        return updatedAtMs;
    }

    /** 基于全部字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof NamespaceConfig)) {
            return false;
        }
        NamespaceConfig that = (NamespaceConfig) o;
        return enabled == that.enabled && updatedAtMs == that.updatedAtMs && namespace.equals(that.namespace)
                && description.equals(that.description);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(namespace, description, enabled, updatedAtMs);
    }
}
