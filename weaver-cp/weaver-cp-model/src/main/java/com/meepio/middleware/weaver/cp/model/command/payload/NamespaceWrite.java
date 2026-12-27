package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;

import java.util.Objects;

/**
 * 命名空间写入载荷：声明命名空间描述与启用状态。
 *
 * <p>{@code updatedAtMs} 由状态机在 apply 时使用日志条目的 {@code proposedAtMs} 填充，
 * 载荷本身不携带时间字段，保证确定性。</p>
 */
public final class NamespaceWrite implements CpWritePayload {
    /** 命名空间名称，非空。 */
    private final String namespace;
    /** 命名空间描述，空值归一化为空串。 */
    private final String description;
    /** 是否启用该命名空间。 */
    private final boolean enabled;

    private NamespaceWrite(String namespace, String description, boolean enabled) {
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        if (namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        this.description = description == null ? "" : description;
        this.enabled = enabled;
    }

    /**
     * 构造命名空间写入载荷。
     *
     * @param namespace   命名空间，非空
     * @param description 描述，可为 null
     * @param enabled     是否启用
     * @return 不可变载荷
     */
    public static NamespaceWrite of(String namespace, String description, boolean enabled) {
        return new NamespaceWrite(namespace, description, enabled);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_NAMESPACE;
    }

    /** @return 命名空间 */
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
}
