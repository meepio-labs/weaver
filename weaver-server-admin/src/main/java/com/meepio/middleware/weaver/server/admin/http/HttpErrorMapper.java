package com.meepio.middleware.weaver.server.admin.http;

import com.meepio.middleware.weaver.common.error.ErrorCode;

/**
 * 业务错误码到管理 HTTP 状态码的唯一映射表。
 *
 * <p>管理 HTTP 只是传输层：响应体中的 {@link ErrorCode} 是唯一权威业务码，HTTP 状态码由本映射派生，
 * 路由与处理器不得自行写死状态码。映射口径与设计 §20.3（错误码 → 传输层映射）保持一致：</p>
 * <ul>
 *   <li>{@code OK} → 200；</li>
 *   <li>{@code INVALID_ARGUMENT} → 400；{@code UNAUTHENTICATED} → 401；{@code PERMISSION_DENIED} → 403；</li>
 *   <li>{@code NOT_FOUND} / {@code SESSION_NOT_FOUND} / {@code SESSION_EXPIRED} → 404；</li>
 *   <li>{@code IDEMPOTENCY_CONFLICT} / {@code NOT_LEADER} → 409；</li>
 *   <li>{@code EPOCH_ROLLBACK} → 412（仅内部节点场景，管理面透传映射）；</li>
 *   <li>{@code RATE_LIMITED} / {@code QUOTA_EXCEEDED} / {@code OVERLOADED} → 429；</li>
 *   <li>{@code UNSUPPORTED} / {@code UNSUPPORTED_VERSION} → 501；</li>
 *   <li>{@code TIMEOUT} → 504；{@code LEADER_UNKNOWN} / {@code UNAVAILABLE} → 503；</li>
 *   <li>{@code INTERNAL} 或未知空码 → 500。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态，纯函数映射。</p>
 *
 * @since 0.1.0
 */
public final class HttpErrorMapper {
    /** 工具类禁止实例化。 */
    private HttpErrorMapper() {
    }

    /**
     * 把业务错误码映射为管理 HTTP 状态码。
     *
     * @param code 业务错误码；为 null 时按 {@link ErrorCode#INTERNAL} 兜底
     * @return 对应 HTTP 状态码
     */
    public static int httpStatus(ErrorCode code) {
        if (code == null) {
            return 500;
        }
        switch (code) {
            case OK:
                return 200;
            case INVALID_ARGUMENT:
                return 400;
            case UNAUTHENTICATED:
                return 401;
            case PERMISSION_DENIED:
                return 403;
            case NOT_FOUND:
            case SESSION_NOT_FOUND:
            case SESSION_EXPIRED:
                return 404;
            case IDEMPOTENCY_CONFLICT:
            case NOT_LEADER:
                return 409;
            case EPOCH_ROLLBACK:
                return 412;
            case RATE_LIMITED:
            case QUOTA_EXCEEDED:
            case OVERLOADED:
                return 429;
            case UNSUPPORTED:
            case UNSUPPORTED_VERSION:
                return 501;
            case TIMEOUT:
                return 504;
            case LEADER_UNKNOWN:
            case UNAVAILABLE:
                return 503;
            case INTERNAL:
            default:
                // 防御性兜底：后续新增错误码若未及时补映射，统一按内部错误处理，避免返回非法状态码。
                return 500;
        }
    }
}
