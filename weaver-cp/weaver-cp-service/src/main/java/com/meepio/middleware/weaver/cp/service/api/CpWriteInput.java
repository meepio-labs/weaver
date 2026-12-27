package com.meepio.middleware.weaver.cp.service.api;

import java.util.Arrays;

/**
 * CP 写入服务的入参（与传输层无关的领域请求对象）。
 *
 * <p>字段与协议 {@code CpWriteRequest} 一一对应：</p>
 * <ul>
 *   <li>{@code operation}：操作类型名称（{@code CpOperation} 枚举名）；</li>
 *   <li>{@code payload}：操作的确定性二进制编码（必须为规范编码，否则拒绝，避免幂等哈希不一致）；</li>
 *   <li>{@code idempotencyKey}：客户端幂等键，可为空（空表示本次写不启用幂等）；</li>
 *   <li>{@code requestHash}：客户端可选提供的请求摘要；非空时必须与服务端重算结果一致；</li>
 *   <li>{@code principal}：操作主体标识，可为空（空时由服务层归一化为匿名主体）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象，payload 构造与读取时均做防御性拷贝。</p>
 */
public final class CpWriteInput {
    /** 操作类型名称，不能为空。 */
    private final String operation;
    /** 操作载荷的确定性编码，不能为空（可为空数组）。 */
    private final byte[] payload;
    /** 客户端幂等键，可为 null（归一化为空串）。 */
    private final String idempotencyKey;
    /** 客户端声明的请求摘要，可为 null（归一化为空串）。 */
    private final String requestHash;
    /** 操作主体标识，可为 null（归一化为空串，由服务层决定默认主体）。 */
    private final String principal;

    private CpWriteInput(String operation, byte[] payload, String idempotencyKey, String requestHash,
                         String principal) {
        this.operation = operation;
        this.payload = Arrays.copyOf(payload, payload.length);
        this.idempotencyKey = idempotencyKey == null ? "" : idempotencyKey;
        this.requestHash = requestHash == null ? "" : requestHash;
        this.principal = principal == null ? "" : principal;
    }

    /**
     * 构造写入入参。
     *
     * @param operation      操作类型名称，不能为空
     * @param payload        操作载荷字节，不能为空（可为空数组）
     * @param idempotencyKey 幂等键，可为 null
     * @param requestHash    请求摘要，可为 null
     * @param principal      主体标识，可为 null
     * @return 不可变入参对象
     */
    public static CpWriteInput of(String operation, byte[] payload, String idempotencyKey,
                                  String requestHash, String principal) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return new CpWriteInput(operation, payload, idempotencyKey, requestHash, principal);
    }

    /** @return 操作类型名称（可能为 null/空，由服务层校验） */
    public String operation() {
        return operation;
    }

    /** @return 操作载荷的防御性拷贝 */
    public byte[] payload() {
        return Arrays.copyOf(payload, payload.length);
    }

    /** @return 幂等键（非 null，可能为空串） */
    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** @return 客户端声明的请求摘要（非 null，可能为空串） */
    public String requestHash() {
        return requestHash;
    }

    /** @return 主体标识（非 null，可能为空串） */
    public String principal() {
        return principal;
    }
}

