package com.meepio.middleware.weaver.server.admin.cp;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * CP 管理写请求：管理 HTTP 层到 CP 转发端口的通用请求模型。
 *
 * <p>字段说明：</p>
 * <ul>
 *   <li>{@code operation}：CP 操作名，取值与 {@code CpOperation} 枚举名一致
 *       （如 {@code PUT_NAMESPACE}、{@code PUT_PERSISTENT_INSTANCE}），由适配器校验；</li>
 *   <li>{@code payload}：结构化载荷（JSON 对象解析后的 Map），由组合根适配器映射为对应的 CP 载荷类型；</li>
 *   <li>{@code idempotencyKey}：幂等键，可为空串（不启用幂等记录）；</li>
 *   <li>{@code requestHash}：调用方可选声明的请求摘要，可为空串（服务端重新计算）；非空时必须与
 *       服务端按规范载荷计算的摘要一致，否则拒绝；</li>
 *   <li>{@code principal}：操作主体，必须由已认证管理主体注入，不能来自请求体。</li>
 * </ul>
 *
 * <p>线程安全：构造时冻结顶层 Map，值对象不可变（嵌套集合视为只读约定，适配器只读不修改）。</p>
 *
 * @since 0.1.0
 */
public final class CpAdminWriteRequest {
    /** CP 操作名。 */
    private final String operation;
    /** 结构化载荷（不可变顶层 Map）。 */
    private final Map<String, Object> payload;
    /** 幂等键，可能为空串。 */
    private final String idempotencyKey;
    /** 调用方声明的请求摘要，可能为空串。 */
    private final String requestHash;
    /** 已认证操作主体。 */
    private final String principal;

    /**
     * 构造 CP 管理写请求。
     *
     * @param operation      CP 操作名，不能为空白
     * @param payload        结构化载荷，可为 null（归一化为空 Map）
     * @param idempotencyKey 幂等键，可为 null/空白（归一化为空串）
     * @param requestHash    请求摘要，可为 null/空白（归一化为空串）
     * @param principal      操作主体，不能为空白
     */
    public CpAdminWriteRequest(String operation, Map<String, Object> payload, String idempotencyKey,
                               String requestHash, String principal) {
        this.operation = requireText(operation, "operation");
        this.payload = payload == null
                ? Collections.<String, Object>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, Object>(payload));
        this.idempotencyKey = optionalText(idempotencyKey);
        this.requestHash = optionalText(requestHash);
        this.principal = requireText(principal, "principal");
    }

    /** 校验必填文本。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value.trim();
    }

    /** 归一化可选文本：null/空白统一为空串。 */
    private static String optionalText(String value) {
        return value == null ? "" : value.trim();
    }

    /** @return CP 操作名 */
    public String operation() {
        return operation;
    }

    /** @return 结构化载荷（不可变顶层 Map） */
    public Map<String, Object> payload() {
        return payload;
    }

    /** @return 幂等键（可能为空串） */
    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** @return 请求摘要（可能为空串） */
    public String requestHash() {
        return requestHash;
    }

    /** @return 操作主体 */
    public String principal() {
        return principal;
    }
}
