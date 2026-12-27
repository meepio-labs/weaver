package com.meepio.middleware.weaver.cp.model.policy;

import java.util.Collection;

/**
 * CP ACL 匹配器：按「主体 + 命名空间 + 服务 + 动作」在 ACL 条目集合上做授权裁决。
 *
 * <p>匹配与默认策略（与设计 §11.1 / {@link AclEntry} 约定一致）：</p>
 * <ol>
 *   <li>ACL 条目集合为空（未配置任何 ACL）→ 默认放行，保持未启用 ACL 时的兼容行为；</li>
 *   <li>字段通配：{@code *} 匹配任意主体、命名空间、服务名或动作；</li>
 *   <li><b>显式拒绝优先</b>：任一命中条目 {@code allow=false} 立即拒绝，即使同时存在允许条目；</li>
 *   <li>存在命中允许条目且无拒绝 → 允许；</li>
 *   <li>已配置 ACL 但没有任何命中条目 → 默认拒绝（白名单语义），避免漏配权限导致越权。</li>
 * </ol>
 *
 * <p>线程安全：纯函数工具类，无状态。</p>
 *
 * @since 0.1.0
 */
public final class AclMatcher {
    /** 通配符。 */
    private static final String WILDCARD = "*";

    /** 工具类，禁止实例化。 */
    private AclMatcher() {
    }

    /**
     * 判断主体是否被允许执行指定动作。
     *
     * @param entries     当前 ACL 条目集合，可为 null/空（空表示未配置 ACL，默认放行）
     * @param principal   主体标识，不能为空
     * @param namespace   目标命名空间，不能为空
     * @param serviceName 目标服务名；命名空间级操作可传 {@code *}
     * @param action      动作（如 READ/WRITE/ADMIN），不能为空
     * @return true 表示允许
     */
    public static boolean isAllowed(Collection<AclEntry> entries, String principal, String namespace,
                                    String serviceName, String action) {
        if (entries == null || entries.isEmpty()) {
            return true;
        }
        if (principal == null || principal.trim().isEmpty()
                || namespace == null || namespace.trim().isEmpty()
                || serviceName == null || serviceName.trim().isEmpty()
                || action == null || action.trim().isEmpty()) {
            return false;
        }
        String targetNamespace = namespace.trim();
        String targetService = serviceName.trim();
        String targetAction = action.trim();
        boolean matchedAllow = false;
        for (AclEntry entry : entries) {
            if (entry == null || !matchesPrincipal(entry, principal)
                    || !matches(entry.namespace(), targetNamespace)
                    || !matches(entry.serviceName(), targetService)
                    || !matches(entry.action(), targetAction)) {
                continue;
            }
            if (!entry.allow()) {
                // 显式拒绝优先于任何允许条目。
                return false;
            }
            matchedAllow = true;
        }
        // 已配置 ACL 时采用白名单语义：无命中允许条目则拒绝。
        return matchedAllow;
    }

    /** 主体支持通配。 */
    private static boolean matchesPrincipal(AclEntry entry, String principal) {
        return WILDCARD.equals(entry.principal()) || entry.principal().equals(principal.trim());
    }

    /** 通用字段匹配：规则为 {@code *} 或与目标精确相等。 */
    private static boolean matches(String ruleValue, String targetValue) {
        return WILDCARD.equals(ruleValue) || ruleValue.equals(targetValue);
    }
}
