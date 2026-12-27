package com.meepio.middleware.weaver.server.admin.auth;

import java.util.Objects;

/**
 * 已认证的管理操作主体：操作人标识 + 角色。
 *
 * <p>由 {@link AdminAuthenticator} 在请求进入路由前解析产出，随后写入响应信封的
 * {@code requestId} 关联审计记录；不可变值对象，可跨线程安全使用。</p>
 */
public final class AdminPrincipal {
    /** 操作人唯一标识（写入 CP 写请求 principal 与审计记录）。 */
    private final String principalId;
    /** 操作人角色，用于接口最低权限校验。 */
    private final AdminRole role;

    /**
     * 构造操作主体。
     *
     * @param principalId 操作人标识，不能为空白
     * @param role        角色，不能为空
     */
    public AdminPrincipal(String principalId, AdminRole role) {
        if (principalId == null || principalId.trim().isEmpty()) {
            throw new IllegalArgumentException("principalId must not be empty");
        }
        this.principalId = principalId.trim();
        this.role = Objects.requireNonNull(role, "role");
    }

    /** @return 操作人标识 */
    public String principalId() {
        return principalId;
    }

    /** @return 操作人角色 */
    public AdminRole role() {
        return role;
    }
}

