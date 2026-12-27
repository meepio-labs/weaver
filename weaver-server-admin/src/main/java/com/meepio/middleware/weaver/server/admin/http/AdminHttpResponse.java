package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.util.Objects;

/**
 * 管理 HTTP 统一响应模型（响应信封的强类型表示）。
 *
 * <p>所有管理接口都使用同一种 JSON 信封：固定包含 {@code code}、{@code message}、{@code requestId}、
 * {@code retryable}，按需包含 {@code retryAfterMs} 与 {@code data}。这样控制台只需实现一套解包逻辑，
 * 也能保证错误码、可重试语义与 {@code requestId} 在三层（传输 / 业务 / 审计）之间一致。</p>
 *
 * <p>不变量：</p>
 * <ul>
 *   <li>HTTP 状态码只通过 {@link HttpErrorMapper#httpStatus(ErrorCode)} 派生，本类不保存独立状态码；</li>
 *   <li>{@code retryable} 只由 {@link ErrorCode#retryable()} 决定，与设计 §20.3 一致；</li>
 *   <li>{@code message} 永不为 null 或空白：成功缺省 {@code OK}，失败缺省为错误码枚举名；</li>
 *   <li>{@code retryAfterMs} 非负，为 0 时信封中省略该字段。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象，承载不可变或只读使用的 {@link JsonNode} 数据视图。</p>
 *
 * @since 0.1.0
 */
public final class AdminHttpResponse {
    /** 权威业务码，决定响应信封 code 与 HTTP 状态码。 */
    private final ErrorCode code;

    /** 结果说明文本（已归一化为非空白）。 */
    private final String message;

    /** 请求标识，用于日志、审计与响应头回显。 */
    private final String requestId;

    /** 建议重试等待毫秒数；0 表示不提供。 */
    private final long retryAfterMs;

    /** 业务数据节点；成功或需要保留业务失败数据时非空，纯错误场景为 null。 */
    private final JsonNode data;

    /** 原始非 JSON 响应体（例如 Prometheus 文本指标）；null 表示使用 JSON 信封。 */
    private final byte[] rawBody;

    /** 原始响应 Content-Type；仅 rawBody 非空时有效。 */
    private final String rawContentType;

    /**
     * 私有构造：统一做消息归一化与参数校验，避免通过工厂方法产生不一致响应。
     *
     * @param code         业务错误码
     * @param message      结果说明，可为 null/空白
     * @param requestId    请求标识，可为 null
     * @param retryAfterMs 重试等待毫秒数，负值归零
     * @param data         业务数据，可为 null
     */
    private AdminHttpResponse(ErrorCode code, String message, String requestId, long retryAfterMs, JsonNode data) {
        this(code, message, requestId, retryAfterMs, data, null, null);
    }

    /**
     * 私有全量构造：支持 JSON 信封或原始文本响应体二选一。
     *
     * @param code           业务错误码
     * @param message        结果说明
     * @param requestId      请求标识
     * @param retryAfterMs   重试等待毫秒数
     * @param data           业务数据节点（JSON 响应）
     * @param rawBody        原始响应体（非 JSON 响应），可为 null
     * @param rawContentType 原始响应 Content-Type，可为 null
     */
    private AdminHttpResponse(ErrorCode code, String message, String requestId, long retryAfterMs, JsonNode data,
                              byte[] rawBody, String rawContentType) {
        this.code = Objects.requireNonNull(code, "code");
        String normalized = message == null ? "" : message.trim();
        if (normalized.isEmpty()) {
            normalized = code == ErrorCode.OK ? "OK" : code.name();
        }
        this.message = normalized;
        this.requestId = requestId == null || requestId.trim().isEmpty() ? "-" : requestId.trim();
        this.retryAfterMs = Math.max(0L, retryAfterMs);
        this.data = data;
        this.rawBody = rawBody == null ? null : rawBody.clone();
        this.rawContentType = rawContentType;
    }

    /**
     * 构造成功响应。
     *
     * @param requestId 请求标识
     * @param message   结果说明，可为空（归一化为 {@code OK}）
     * @param data      业务数据，可为 null
     * @return 成功响应
     */
    public static AdminHttpResponse success(String requestId, String message, JsonNode data) {
        return new AdminHttpResponse(ErrorCode.OK, message, requestId, 0L, data);
    }

    /**
     * 构造错误响应（无业务数据、无重试提示）。
     *
     * @param requestId 请求标识
     * @param code      业务错误码
     * @param message   错误说明，可为空（归一化为错误码名）
     * @return 错误响应
     */
    public static AdminHttpResponse error(String requestId, ErrorCode code, String message) {
        return new AdminHttpResponse(code, message, requestId, 0L, null);
    }

    /**
     * 构造带重试提示的错误响应。
     *
     * @param requestId    请求标识
     * @param code         业务错误码
     * @param message      错误说明
     * @param retryAfterMs 建议重试等待毫秒数
     * @return 错误响应
     */
    public static AdminHttpResponse error(String requestId, ErrorCode code, String message, long retryAfterMs) {
        return new AdminHttpResponse(code, message, requestId, retryAfterMs, null);
    }

    /**
     * 构造保留业务数据的错误响应（例如 CP 写业务失败时仍返回 cpRev / payload）。
     *
     * @param requestId 请求标识
     * @param code      业务错误码
     * @param message   错误说明
     * @param data      业务数据，可为 null
     * @return 错误响应
     */
    public static AdminHttpResponse error(String requestId, ErrorCode code, String message, JsonNode data) {
        return new AdminHttpResponse(code, message, requestId, 0L, data);
    }

    /**
     * 构造带重试提示与业务数据的错误响应。
     *
     * @param requestId    请求标识
     * @param code         业务错误码
     * @param message      错误说明
     * @param retryAfterMs 建议重试等待毫秒数
     * @param data         业务数据，可为 null
     * @return 错误响应
     */
    public static AdminHttpResponse error(String requestId, ErrorCode code, String message, long retryAfterMs,
                                          JsonNode data) {
        return new AdminHttpResponse(code, message, requestId, retryAfterMs, data);
    }

    /**
     * 构造原始文本响应（非 JSON 信封），例如 Prometheus 文本指标或健康探针纯文本。
     *
     * <p>HTTP 状态码仍由 {@code code} 经 {@link HttpErrorMapper} 派生；写回时使用
     * {@code rawContentType} 与 {@code rawBody}，不再套 JSON 信封。</p>
     *
     * @param requestId      请求标识
     * @param code           业务错误码（决定 HTTP 状态码）
     * @param contentType    响应 Content-Type，不能为空
     * @param body           原始响应体，不能为空
     * @return 原始响应
     */
    public static AdminHttpResponse raw(String requestId, ErrorCode code, String contentType, byte[] body) {
        if (contentType == null || contentType.trim().isEmpty()) {
            throw new IllegalArgumentException("raw response contentType must not be empty");
        }
        if (body == null) {
            throw new IllegalArgumentException("raw response body must not be null");
        }
        return new AdminHttpResponse(code, code == null ? null : code.name(), requestId, 0L, null,
                body, contentType.trim());
    }

    /** @return 权威业务错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 归一化后的结果说明 */
    public String message() {
        return message;
    }

    /** @return 请求标识 */
    public String requestId() {
        return requestId;
    }

    /** @return 建议重试等待毫秒数（0 表示无建议） */
    public long retryAfterMs() {
        return retryAfterMs;
    }

    /** @return 业务数据节点，可为 null */
    public JsonNode data() {
        return data;
    }

    /** @return 原始响应体（非 JSON 响应时非 null）；返回副本防止外部修改 */
    public byte[] rawBody() {
        return rawBody == null ? null : rawBody.clone();
    }

    /** @return 原始响应 Content-Type；非原始响应时为 null */
    public String rawContentType() {
        return rawContentType;
    }

    /** @return 是否为原始文本响应（非 JSON 信封） */
    public boolean isRaw() {
        return rawBody != null;
    }

    /** @return 由业务错误码派生的 HTTP 状态码 */
    public int status() {
        return HttpErrorMapper.httpStatus(code);
    }

    /** @return 是否可重试（只由业务错误码决定） */
    public boolean retryable() {
        return code.retryable();
    }
}
