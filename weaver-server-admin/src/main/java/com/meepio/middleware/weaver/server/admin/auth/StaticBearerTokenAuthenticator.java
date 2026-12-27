package com.meepio.middleware.weaver.server.admin.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;

/**
 * 静态 Bearer Token 认证器：按配置的令牌规格（{@code principalId:role:token}）匹配请求。
 *
 * <p>用途：内网部署与自动化测试的首版管理面认证。实现要点：</p>
 * <ul>
 *   <li>令牌规格为空时拒绝一切请求（默认拒绝，避免未配置即无鉴权）；</li>
 *   <li>令牌比较使用 {@link MessageDigest#isEqual(byte[], byte[])} 常量时间比较，避免时序侧信道；</li>
 *   <li>所有令牌必须等长后才可安全比较？不需要——按候选令牌逐条常量时间比较即可；</li>
 *   <li>规格非法在构造期立即失败，避免带病启动。</li>
 * </ul>
 */
public final class StaticBearerTokenAuthenticator implements AdminAuthenticator {
    /** Bearer 前缀（大小写不敏感匹配，这里使用标准写法）。 */
    private static final String BEARER_PREFIX = "Bearer ";

    /** 配置的令牌条目列表（不可变）。 */
    private final List<TokenEntry> entries;

    /**
     * 以令牌规格列表构造认证器。
     *
     * @param tokenSpecs 令牌规格列表，每条格式 {@code principalId:role:token}，允许为空列表
     * @throws IllegalArgumentException 规格为空或格式非法时
     */
    public StaticBearerTokenAuthenticator(List<String> tokenSpecs) {
        List<TokenEntry> parsed = new ArrayList<TokenEntry>();
        if (tokenSpecs != null) {
            for (String spec : tokenSpecs) {
                parsed.add(TokenEntry.parse(spec));
            }
        }
        this.entries = parsed;
    }

    @Override
    public AdminPrincipal authenticate(String authorization) {
        if (authorization == null || entries.isEmpty()) {
            // 无认证头或未配置任何令牌：一律视为未认证（默认拒绝）。
            return null;
        }
        String token;
        if (authorization.startsWith(BEARER_PREFIX)) {
            token = authorization.substring(BEARER_PREFIX.length()).trim();
        } else if (authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            // 兼容大小写不同的 "bearer " 前缀。
            token = authorization.substring(BEARER_PREFIX.length()).trim();
        } else {
            return null;
        }
        if (token.isEmpty()) {
            return null;
        }
        byte[] presented = token.getBytes(StandardCharsets.UTF_8);
        // 遍历所有条目并做常量时间比较，命中即返回；不在循环中提前退出比较动作。
        for (TokenEntry entry : entries) {
            if (MessageDigest.isEqual(entry.tokenBytes, presented)) {
                return new AdminPrincipal(entry.principalId, entry.role);
            }
        }
        return null;
    }

    /** @return 已配置的令牌条目数量（诊断用，不暴露明文） */
    public int tokenCount() {
        return entries.size();
    }

    /** 单条令牌规格解析结果：主体 + 角色 + 令牌字节。 */
    private static final class TokenEntry {
        /** 操作人标识。 */
        private final String principalId;
        /** 操作人角色。 */
        private final AdminRole role;
        /** 令牌 UTF-8 字节，用于常量时间比较。 */
        private final byte[] tokenBytes;

        private TokenEntry(String principalId, AdminRole role, String token) {
            this.principalId = principalId;
            this.role = role;
            this.tokenBytes = token.getBytes(StandardCharsets.UTF_8);
        }

        /**
         * 解析 {@code principalId:role:token} 规格。
         *
         * <p>使用 {@code split(..., 3)} 保证 token 内允许出现冒号；任何一段为空都视为非法规格。</p>
         */
        private static TokenEntry parse(String spec) {
            if (spec == null || spec.trim().isEmpty()) {
                throw new IllegalArgumentException("admin token spec must not be empty");
            }
            String[] parts = spec.trim().split(":", 3);
            if (parts.length != 3 || parts[0].trim().isEmpty() || parts[1].trim().isEmpty()) {
                throw new IllegalArgumentException("invalid admin token spec, expected principalId:role:token");
            }
            AdminRole role = AdminRole.parse(parts[1]);
            if (role == null) {
                throw new IllegalArgumentException("unknown admin role in token spec: " + parts[1]);
            }
            if (parts[2].trim().isEmpty()) {
                throw new IllegalArgumentException("admin token value must not be empty");
            }
            return new TokenEntry(parts[0].trim(), role, parts[2].trim());
        }
    }
}

