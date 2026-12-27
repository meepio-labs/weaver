package com.meepio.middleware.weaver.cp.model.result;

import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.util.Arrays;
import java.util.Objects;

/**
 * CP 写操作业务结果，也是幂等表保存并可完整重放的“首次结果”。
 *
 * <p>幂等重放要求返回与第一次完全一致的业务结果（返回码、消息、响应体、cpRev、资源版本），
 * 因此本类所有字段都进入幂等记录与状态机快照，且必须可确定性序列化。</p>
 *
 * <p>{@code payload} 默认上限 64KB（由状态机配置），超限写入会被确定性拒绝。</p>
 *
 * <p>线程安全：不可变值对象；payload 在构造与读取时做防御性拷贝。</p>
 */
public final class CpWriteResult {
    /** 业务错误码，不能为空。 */
    private final ErrorCode code;
    /** 结果描述信息，空值归一化为空串。 */
    private final String message;
    /** 业务响应体字节（确定性编码），不能为空（可为空数组）。 */
    private final byte[] payload;
    /** 结果对应的 CP 版本（成功时为 Raft appliedIndex；失败时为 0）。 */
    private final long cpRev;
    /** 资源版本（成功时为状态机生成的版本字符串；失败时为空串）。 */
    private final String resourceVersion;

    private CpWriteResult(ErrorCode code, String message, byte[] payload, long cpRev, String resourceVersion) {
        this.code = Objects.requireNonNull(code, "code");
        this.message = message == null ? "" : message;
        this.payload = Objects.requireNonNull(payload, "payload").clone();
        this.cpRev = cpRev;
        this.resourceVersion = resourceVersion == null ? "" : resourceVersion;
    }

    /**
     * 构造成功结果（消息为空）。
     *
     * @param payload         业务响应体，不能为空（可为空数组）
     * @param cpRev           本次写入的 CP 版本（appliedIndex）
     * @param resourceVersion 资源版本，可为 null
     * @return 成功结果
     */
    public static CpWriteResult ok(byte[] payload, long cpRev, String resourceVersion) {
        return new CpWriteResult(ErrorCode.OK, "", payload, cpRev, resourceVersion);
    }

    /**
     * 构造成功结果。
     *
     * @param message         结果消息，可为 null
     * @param payload         业务响应体，不能为空（可为空数组）
     * @param cpRev           本次写入的 CP 版本（appliedIndex）
     * @param resourceVersion 资源版本，可为 null
     * @return 成功结果
     */
    public static CpWriteResult ok(String message, byte[] payload, long cpRev, String resourceVersion) {
        return new CpWriteResult(ErrorCode.OK, message, payload, cpRev, resourceVersion);
    }

    /**
     * 构造失败结果（cpRev=0，resourceVersion 为空串）。
     *
     * @param code    非 {@link ErrorCode#OK} 的错误码，不能为空
     * @param message 错误信息，可为 null
     * @return 失败结果
     */
    public static CpWriteResult failure(ErrorCode code, String message) {
        if (code == ErrorCode.OK) {
            throw new IllegalArgumentException("failure result must not use OK");
        }
        return new CpWriteResult(code, message, new byte[0], 0L, "");
    }

    /**
     * 从持久化快照/幂等表完整还原首次业务结果。
     *
     * <p>与 {@link #ok} / {@link #failure} 不同，本方法允许携带任意错误码与原始
     * {@code cpRev}/{@code resourceVersion}，用于状态机快照恢复和幂等重放时保证
     * “与第一次完全一致”的结果语义；常规业务代码不应调用本方法伪造结果。</p>
     *
     * @param code            业务错误码，不能为空
     * @param message         结果消息，可为 null（归一化为空串）
     * @param payload         业务响应体，不能为空（可为空数组）
     * @param cpRev           结果对应的 CP 版本
     * @param resourceVersion 资源版本，可为 null（归一化为空串）
     * @return 还原后的写结果
     */
    public static CpWriteResult restore(ErrorCode code, String message, byte[] payload, long cpRev,
                                        String resourceVersion) {
        return new CpWriteResult(code, message, payload, cpRev, resourceVersion);
    }

    /** @return 业务错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 结果消息 */
    public String message() {
        return message;
    }

    /** @return 业务响应体的防御性拷贝 */
    public byte[] payload() {
        return payload.clone();
    }

    /** @return 业务响应体字节长度 */
    public int payloadLength() {
        return payload.length;
    }

    /** @return CP 版本（appliedIndex 或 0） */
    public long cpRev() {
        return cpRev;
    }

    /** @return 资源版本（可能为空串） */
    public String resourceVersion() {
        return resourceVersion;
    }

    /** @return 是否成功 */
    public boolean success() {
        return code == ErrorCode.OK;
    }

    /** 基于全部字段判断相等（payload 按字节内容比较）。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CpWriteResult)) {
            return false;
        }
        CpWriteResult that = (CpWriteResult) o;
        return cpRev == that.cpRev && code == that.code && message.equals(that.message)
                && Arrays.equals(payload, that.payload) && resourceVersion.equals(that.resourceVersion);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        int result = Objects.hash(code, message, cpRev, resourceVersion);
        return 31 * result + Arrays.hashCode(payload);
    }
}
