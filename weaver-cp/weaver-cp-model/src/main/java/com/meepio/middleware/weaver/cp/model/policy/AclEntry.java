package com.meepio.middleware.weaver.cp.model.policy;

import java.util.Objects;

/**
 * CP ACL 策略条目：某主体对某命名空间/服务可执行某动作的允许或拒绝规则。
 *
 * <p>ACL 策略变更写走 CP（Raft），读侧允许使用 {@code LocalCacheRead} 缓存加速，
 * 但接受传播窗口；高危操作（删除命名空间、修改配额等）必须在 Leader 侧做权威二次校验。
 * 本对象只保存状态，不包含匹配逻辑（匹配由后续安全模块实现）。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class AclEntry {
    /** 条目标识（状态机定位与删除使用），非空。 */
    private final String entryId;
    /** 主体标识（用户/应用账号），非空。 */
    private final String principal;
    /** 命名空间；{@code *} 表示通配。 */
    private final String namespace;
    /** 服务名；{@code *} 表示通配。 */
    private final String serviceName;
    /** 动作（例如 READ、WRITE、ADMIN），非空。 */
    private final String action;
    /** 是否允许；false 表示显式拒绝（拒绝优先于允许由匹配器实现）。 */
    private final boolean allow;

    private AclEntry(String entryId, String principal, String namespace, String serviceName, String action,
                     boolean allow) {
        this.entryId = requireNonEmpty(entryId, "entryId");
        this.principal = requireNonEmpty(principal, "principal");
        this.namespace = wildcardOrValue(namespace);
        this.serviceName = wildcardOrValue(serviceName);
        this.action = requireNonEmpty(action, "action");
        this.allow = allow;
    }

    /**
     * 构造 ACL 条目。
     *
     * @param entryId     条目标识，非空
     * @param principal   主体标识，非空
     * @param namespace   命名空间，null/空串归一化为 {@code *}
     * @param serviceName 服务名，null/空串归一化为 {@code *}
     * @param action      动作，非空
     * @param allow       是否允许
     * @return 不可变 ACL 条目
     */
    public static AclEntry of(String entryId, String principal, String namespace, String serviceName,
                              String action, boolean allow) {
        return new AclEntry(entryId, principal, namespace, serviceName, action, allow);
    }

    /** @return 条目标识 */
    public String entryId() {
        return entryId;
    }

    /** @return 主体标识 */
    public String principal() {
        return principal;
    }

    /** @return 命名空间（可能为 {@code *}） */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名（可能为 {@code *}） */
    public String serviceName() {
        return serviceName;
    }

    /** @return 动作 */
    public String action() {
        return action;
    }

    /** @return 是否允许 */
    public boolean allow() {
        return allow;
    }

    /** 基于全部字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AclEntry)) {
            return false;
        }
        AclEntry that = (AclEntry) o;
        return allow == that.allow && entryId.equals(that.entryId) && principal.equals(that.principal)
                && namespace.equals(that.namespace) && serviceName.equals(that.serviceName)
                && action.equals(that.action);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(entryId, principal, namespace, serviceName, action, allow);
    }

    /** 必填字符串校验：非 null 且非空。 */
    private static String requireNonEmpty(String value, String field) {
        Objects.requireNonNull(value, field);
        if (value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    /** 通配字段归一化：null/空串转 {@code *}。 */
    private static String wildcardOrValue(String value) {
        return value == null || value.isEmpty() ? "*" : value;
    }
}
