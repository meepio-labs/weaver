package com.meepio.middleware.weaver.server.admin.auth;

/**
 * 管理面认证扩展点：把 HTTP {@code Authorization} 头解析为管理操作主体。
 *
 * <p>默认实现为 {@link StaticBearerTokenAuthenticator}（内网/测试用静态令牌）；
 * 生产接入内部 SSO 时替换本接口实现即可，路由、审计、权限校验逻辑无需改动。</p>
 *
 * <p>约定：认证失败必须返回 {@code null}（或抛出 {@link IllegalArgumentException}），
 * 由 HTTP 适配层统一映射为 {@code UNAUTHENTICATED}；本接口不得返回匿名主体。</p>
 */
public interface AdminAuthenticator {
    /**
     * 认证一次管理请求。
     *
     * @param authorization HTTP {@code Authorization} 请求头原始值，可能为 null
     * @return 认证通过返回操作主体；未通过返回 null
     */
    AdminPrincipal authenticate(String authorization);
}

