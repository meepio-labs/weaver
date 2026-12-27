package com.meepio.middleware.weaver.cp.model.idempotency;

import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * 幂等表记录：随 CP 状态机快照持久化，用于重复请求返回与首次完全一致的结果。
 *
 * <p>确定性约束：</p>
 * <ul>
 *   <li>{@code proposedAtMs} 取首次写入命令携带的日志时间戳，GC 过期判定只比较命令间的时间戳，
 *       不读取任何副本的本地墙钟；</li>
 *   <li>{@code recordSeq} 是状态机 apply 序中单调递增的写入序号，用于同一时间戳下的确定性淘汰顺序。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class IdempotencyRecord {
    /** 幂等键，不能为空。 */
    private final IdempotencyKey key;
    /** 首次请求的请求摘要，用于识别同 key 不同内容冲突，不能为空。 */
    private final String requestHash;
    /** 首次写入的业务结果，不能为空。 */
    private final CpWriteResult result;
    /** 首次写入命令携带的 proposedAtMs，用于确定性时间窗口 GC。 */
    private final long proposedAtMs;
    /** 写入序号（状态机确定性自增），用于确定性有序淘汰。 */
    private final long recordSeq;

    private IdempotencyRecord(IdempotencyKey key, String requestHash, CpWriteResult result,
                              long proposedAtMs, long recordSeq) {
        this.key = Objects.requireNonNull(key, "key");
        this.requestHash = Objects.requireNonNull(requestHash, "requestHash");
        this.result = Objects.requireNonNull(result, "result");
        this.proposedAtMs = proposedAtMs;
        this.recordSeq = recordSeq;
    }

    /**
     * 构造幂等记录。
     *
     * @param key           幂等键，不能为空
     * @param requestHash   请求摘要，不能为空
     * @param result        首次业务结果，不能为空
     * @param proposedAtMs  首次写入命令的 proposedAtMs
     * @param recordSeq     确定性写入序号
     * @return 不可变幂等记录
     */
    public static IdempotencyRecord of(IdempotencyKey key, String requestHash, CpWriteResult result,
                                       long proposedAtMs, long recordSeq) {
        return new IdempotencyRecord(key, requestHash, result, proposedAtMs, recordSeq);
    }

    /** @return 幂等键 */
    public IdempotencyKey key() {
        return key;
    }

    /** @return 请求摘要 */
    public String requestHash() {
        return requestHash;
    }

    /** @return 首次业务结果 */
    public CpWriteResult result() {
        return result;
    }

    /** @return 首次写入命令的 proposedAtMs */
    public long proposedAtMs() {
        return proposedAtMs;
    }

    /** @return 确定性写入序号 */
    public long recordSeq() {
        return recordSeq;
    }

    /**
     * 估算记录占用字节数：响应体 + 消息 + 主体/幂等键等标识的 UTF-8 字节，
     * 用于幂等表大小指标与可观测性，不参与业务判定。
     *
     * @return 估算字节数
     */
    public long estimatedBytes() {
        return result.payloadLength()
                + result.message().getBytes(StandardCharsets.UTF_8).length
                + result.resourceVersion().getBytes(StandardCharsets.UTF_8).length
                + requestHash.getBytes(StandardCharsets.UTF_8).length
                + key.principalId().getBytes(StandardCharsets.UTF_8).length
                + key.idempotencyKey().getBytes(StandardCharsets.UTF_8).length
                + 64L;
    }
}
