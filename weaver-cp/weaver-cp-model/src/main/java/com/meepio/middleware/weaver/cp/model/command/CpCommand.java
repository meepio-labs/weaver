package com.meepio.middleware.weaver.cp.model.command;

import java.util.Objects;

/**
 * 进入 Raft 日志与状态机的 CP 写命令（确定性载荷）。
 *
 * <p>设计约束：</p>
 * <ul>
 *   <li>{@code proposedAtMs} 由 Leader propose 时写入日志条目并随日志复制，所有副本 apply 时只读该值，
 *       禁止在 apply 中使用本地墙钟，保证幂等表 GC 与更新时间字段在所有副本上完全一致；</li>
 *   <li>{@code requestHash} 是操作类型 + 规范化 payload 的稳定摘要，用于幂等重复请求比对；</li>
 *   <li>{@code payload} 是操作参数的自定义确定性二进制编码（由 {@code weaver-cp-raft} 的编解码器生成/解析），
 *       命令模型本身不依赖任何序列化框架。</li>
 * </ul>

 * <p>线程安全：不可变值对象；payload 在构造与读取时做防御性拷贝。</p>
 */
public final class CpCommand {
    /** 操作类型，不能为空。 */
    private final CpOperation operation;
    /** 发起操作的主体标识，用于幂等键隔离与审计，非空。 */
    private final String principal;
    /** 客户端幂等键；为空表示本次写不启用幂等记录。 */
    private final String idempotencyKey;
    /** 请求摘要（操作类型 + 规范化 payload），用于幂等冲突判定，非空。 */
    private final String requestHash;
    /** 命令提交时间（毫秒），由 Leader 生成并随日志复制，用于确定性更新/GC 判定。 */
    private final long proposedAtMs;
    /** 操作参数确定性编码字节，不能为空（可为空数组）。 */
    private final byte[] payload;

    private CpCommand(CpOperation operation, String principal, String idempotencyKey, String requestHash,
                      long proposedAtMs, byte[] payload) {
        this.operation = Objects.requireNonNull(operation, "operation");
        this.principal = Objects.requireNonNull(principal, "principal");
        if (principal.isEmpty()) {
            throw new IllegalArgumentException("principal must not be empty");
        }
        this.idempotencyKey = idempotencyKey == null ? "" : idempotencyKey;
        this.requestHash = Objects.requireNonNull(requestHash, "requestHash");
        if (requestHash.isEmpty()) {
            throw new IllegalArgumentException("requestHash must not be empty");
        }
        this.proposedAtMs = proposedAtMs;
        byte[] copy = Objects.requireNonNull(payload, "payload").clone();
        this.payload = copy;
    }

    /**
     * 构造 CP 命令。
     *
     * @param operation      操作类型，不能为空
     * @param principal      主体标识，非空
     * @param idempotencyKey 幂等键，可为 null（归一化为空串，表示不启用幂等）
     * @param requestHash    请求摘要，非空
     * @param proposedAtMs   提交时间（毫秒），Leader 生成并随日志复制
     * @param payload        参数确定性编码字节，不能为空（可为空数组）
     * @return 不可变命令对象
     */
    public static CpCommand of(CpOperation operation, String principal, String idempotencyKey,
                               String requestHash, long proposedAtMs, byte[] payload) {
        return new CpCommand(operation, principal, idempotencyKey, requestHash, proposedAtMs, payload);
    }

    /** @return 操作类型 */
    public CpOperation operation() {
        return operation;
    }

    /** @return 主体标识 */
    public String principal() {
        return principal;
    }

    /** @return 幂等键，可能为空串 */
    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** @return 请求摘要 */
    public String requestHash() {
        return requestHash;
    }

    /** @return 提交时间（毫秒） */
    public long proposedAtMs() {
        return proposedAtMs;
    }

    /** @return 参数编码字节的防御性拷贝 */
    public byte[] payload() {
        return payload.clone();
    }

    /** @return 参数编码字节长度 */
    public int payloadLength() {
        return payload.length;
    }
}
