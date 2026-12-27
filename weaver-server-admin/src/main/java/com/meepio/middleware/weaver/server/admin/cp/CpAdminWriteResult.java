package com.meepio.middleware.weaver.server.admin.cp;

import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.util.Objects;

/**
 * CP 管理写结果：CP 状态机业务结果的管理视图。
 *
 * <p>口径对齐 {@code CpWriteResult}：{@code code == OK} 表示成功；业务失败（如幂等冲突、校验失败）
 * 通过 {@code code} 与 {@code message} 表达并映射为对应 HTTP 状态码；{@code replayed} 表示本次是
 * 幂等重放（返回与首次完全一致的业务结果）。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class CpAdminWriteResult {
    /** 业务结果错误码。 */
    private final ErrorCode code;
    /** 结果/错误消息。 */
    private final String message;
    /** CP 结果载荷字节（可为空数组，JSON 输出时 Base64 编码）。 */
    private final byte[] payload;
    /** 写后 CP 版本（Raft appliedIndex）；失败时可能为 0。 */
    private final long cpRev;
    /** 资源版本标识（成功时非空，失败时为空串）。 */
    private final String resourceVersion;
    /** 是否为幂等重放。 */
    private final boolean replayed;

    /**
     * 构造 CP 管理写结果。
     *
     * @param code            业务错误码，不能为空
     * @param message         结果消息，可为 null（归一化为空串）
     * @param payload         结果载荷字节，可为 null（归一化为空数组）
     * @param cpRev           CP 版本（Raft appliedIndex），不能为负数
     * @param resourceVersion 资源版本标识，可为 null（归一化为空串）
     * @param replayed        是否幂等重放
     */
    public CpAdminWriteResult(ErrorCode code, String message, byte[] payload, long cpRev,
                              String resourceVersion, boolean replayed) {
        this.code = Objects.requireNonNull(code, "code");
        if (cpRev < 0L) {
            throw new IllegalArgumentException("cpRev must not be negative: " + cpRev);
        }
        this.message = message == null ? "" : message;
        this.payload = payload == null ? new byte[0] : payload.clone();
        this.cpRev = cpRev;
        this.resourceVersion = resourceVersion == null ? "" : resourceVersion;
        this.replayed = replayed;
    }

    /** @return 业务错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 结果消息 */
    public String message() {
        return message;
    }

    /** @return 结果载荷字节的防御性拷贝 */
    public byte[] payload() {
        return payload.clone();
    }

    /** @return CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 资源版本标识 */
    public String resourceVersion() {
        return resourceVersion;
    }

    /** @return 是否幂等重放 */
    public boolean replayed() {
        return replayed;
    }

    /** @return 业务是否成功（错误码为 OK） */
    public boolean success() {
        return code == ErrorCode.OK;
    }
}
