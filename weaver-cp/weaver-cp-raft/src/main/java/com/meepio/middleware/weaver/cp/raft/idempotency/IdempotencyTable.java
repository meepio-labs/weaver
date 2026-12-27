package com.meepio.middleware.weaver.cp.raft.idempotency;

import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * CP 幂等表（状态机内部状态，随快照持久化与恢复）。
 *
 * <p>确定性设计：</p>
 * <ul>
 *   <li>主索引：{@code IdempotencyKey -> IdempotencyRecord} 有序 Map，保证快照序列化顺序稳定；</li>
 *   <li>淘汰索引：{@code (proposedAtMs, recordSeq) -> IdempotencyKey} 有序 Set，
 *       使时间窗口 GC 与数量上限淘汰均为 O(log n)，且所有副本执行顺序与结果完全一致；</li>
 *   <li>GC 入参只来自已 apply 命令携带的 {@code proposedAtMs}，本类不读取任何本地时钟；</li>
 *   <li>{@code recordSeq} 单调递增，用于同一时间戳下的稳定淘汰顺序与快照恢复后延续。</li>
 * </ul>
 *
 * <p>线程安全：非线程安全，由状态机 apply 串行独占。</p>
 */
public final class IdempotencyTable {
    /** 幂等策略。 */
    private final IdempotencyPolicy policy;
    /** 主索引：幂等键 -> 记录，按幂等键有序。 */
    private final TreeMap<IdempotencyKey, IdempotencyRecord> records = new TreeMap<IdempotencyKey, IdempotencyRecord>();
    /** 淘汰索引：按 (proposedAtMs, recordSeq) 升序排列，队首即最旧记录。 */
    private final TreeSet<EvictionOrder> evictionOrder = new TreeSet<EvictionOrder>();
    /** 下一个幂等写入序号（写入前自增，保证从 1 开始）。 */
    private long nextSequence = 0L;
    /** 当前全部记录的估算字节数合计，用于表大小指标。 */
    private long estimatedBytes = 0L;
    /** 累计 GC 淘汰条目数（含时间窗口过期与数量上限淘汰）。 */
    private long totalGcRemoved = 0L;

    /**
     * 构造幂等表。
     *
     * @param policy 幂等策略，不能为空
     */
    public IdempotencyTable(IdempotencyPolicy policy) {
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    /** @return 幂等策略 */
    public IdempotencyPolicy policy() {
        return policy;
    }

    /**
     * 按幂等键查找既有记录。
     *
     * @param key 幂等键，不能为空
     * @return 命中则返回既有记录
     */
    public Optional<IdempotencyRecord> find(IdempotencyKey key) {
        return Optional.ofNullable(records.get(Objects.requireNonNull(key, "key")));
    }

    /**
     * 执行确定性 GC：先按时间窗口清理过期记录，再执行数量上限淘汰。
     *
     * <p>流程：</p>
     * <ol>
     *   <li>从淘汰索引队首开始检查，凡是满足 {@code watermark - proposedAtMs > retentionMs} 的
     *       记录都移除；由于索引按 proposedAtMs 升序，遇到第一条未过期记录即可停止；</li>
     *   <li>若剩余条目仍超过 {@code maxEntries}，继续从队首淘汰最旧记录。</li>
     * </ol>
     *
     * @param watermarkProposedAtMs 本次已 apply 命令携带的 {@code proposedAtMs}（单调水位）
     * @return 本次 GC 清除的条目数
     */
    public int gc(long watermarkProposedAtMs) {
        int removed = 0;
        while (!evictionOrder.isEmpty()) {
            EvictionOrder oldest = evictionOrder.first();
            if (!policy.isExpired(watermarkProposedAtMs, oldest.proposedAtMs)) {
                // 淘汰索引按 proposedAtMs 升序，队首未过期则后续记录都不会过期（或受时钟回拨影响更小）。
                break;
            }
            removeByOrder(oldest);
            removed++;
        }
        while (records.size() > policy.maxEntries()) {
            EvictionOrder oldest = evictionOrder.first();
            removeByOrder(oldest);
            removed++;
        }
        totalGcRemoved += removed;
        return removed;
    }

    /**
     * 写入一条幂等记录并分配确定性序号；调用方负责先完成冲突判定与响应体上限检查。
     *
     * <p>写入前先以 {@code proposedAtMs} 水位执行 GC，写入后若因保留新记录导致条目超限，
     * 则在淘汰最旧记录时保留本次新写入的键，避免刚写入的记录被立即淘汰造成重试失效。</p>
     *
     * @param key           幂等键，非空
     * @param requestHash   请求摘要，非空
     * @param result        首次业务结果，非空
     * @param proposedAtMs  首次写入命令携带的 proposedAtMs
     * @return 新写入的幂等记录
     */
    public IdempotencyRecord put(IdempotencyKey key, String requestHash, CpWriteResult result,
                                 long proposedAtMs) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(requestHash, "requestHash");
        Objects.requireNonNull(result, "result");
        // 先按当前日志时间水位清理过期记录，保证 GC 在多副本上的输入完全一致。
        gc(proposedAtMs);
        // 数量上限兜底：为本次新记录预留一个位置，且优先淘汰已存在的旧记录。
        while (records.size() >= policy.maxEntries() && !records.isEmpty()) {
            EvictionOrder oldest = evictionOrder.first();
            removeByOrder(oldest);
            totalGcRemoved++;
        }
        long sequence = ++nextSequence;
        IdempotencyRecord record = IdempotencyRecord.of(key, requestHash, result, proposedAtMs, sequence);
        IdempotencyRecord previous = records.put(key, record);
        if (previous != null) {
            // 正常路径不会覆盖已有键；若发生则同步修正索引与字节计数，保持表内一致。
            evictionOrder.remove(EvictionOrder.of(previous));
            estimatedBytes -= previous.estimatedBytes();
        }
        evictionOrder.add(EvictionOrder.of(record));
        estimatedBytes += record.estimatedBytes();
        return record;
    }

    /**
     * 从快照恢复幂等表：整体替换记录、序号与统计值，并重建淘汰索引。
     *
     * @param restoredRecords 快照中的幂等记录（可为空 Map）
     * @param restoredSequence 快照中的下一个写入序号
     */
    public void restore(Map<IdempotencyKey, IdempotencyRecord> restoredRecords, long restoredSequence) {
        records.clear();
        evictionOrder.clear();
        estimatedBytes = 0L;
        nextSequence = Math.max(0L, restoredSequence);
        if (restoredRecords != null) {
            for (Map.Entry<IdempotencyKey, IdempotencyRecord> entry : restoredRecords.entrySet()) {
                IdempotencyRecord record = entry.getValue();
                if (record == null) {
                    continue;
                }
                records.put(entry.getKey(), record);
                evictionOrder.add(EvictionOrder.of(record));
                estimatedBytes += record.estimatedBytes();
                // 恢复序号至少不小于快照中已有记录的最大序号，防止损坏快照导致序号回退重复。
                if (record.recordSeq() > nextSequence) {
                    nextSequence = record.recordSeq();
                }
            }
        }
    }

    /** @return 当前条目数 */
    public int size() {
        return records.size();
    }

    /** @return 当前条目的估算总字节数 */
    public long estimatedBytes() {
        return estimatedBytes;
    }

    /** @return 下一个待分配的写入序号 */
    public long nextSequence() {
        return nextSequence;
    }

    /** @return 累计 GC 淘汰条目数（用于指标增量计算） */
    public long totalGcRemoved() {
        return totalGcRemoved;
    }

    /** @return 全部记录的有序只读副本（用于快照生成） */
    public Map<IdempotencyKey, IdempotencyRecord> records() {
        return Collections.unmodifiableMap(new TreeMap<IdempotencyKey, IdempotencyRecord>(records));
    }

    /** 按淘汰索引移除单条记录并同步字节计数。 */
    private void removeByOrder(EvictionOrder order) {
        evictionOrder.remove(order);
        IdempotencyRecord record = records.remove(order.key);
        if (record != null) {
            estimatedBytes -= record.estimatedBytes();
        }
    }

    /**
     * 淘汰排序键：先按 {@code proposedAtMs} 升序，再按 {@code recordSeq} 升序。
     * <p>使用 key 作为最终打破平局的字段（recordSeq 唯一，实际上不会到达），保证 compareTo 与 equals 一致。</p>
     */
    private static final class EvictionOrder implements Comparable<EvictionOrder> {
        /** 记录写入时的 proposedAtMs。 */
        private final long proposedAtMs;
        /** 记录写入序号（唯一）。 */
        private final long recordSeq;
        /** 记录对应的幂等键，用于回查并删除主索引条目。 */
        private final IdempotencyKey key;

        private EvictionOrder(long proposedAtMs, long recordSeq, IdempotencyKey key) {
            this.proposedAtMs = proposedAtMs;
            this.recordSeq = recordSeq;
            this.key = key;
        }

        /** 由幂等记录构造淘汰排序键。 */
        static EvictionOrder of(IdempotencyRecord record) {
            return new EvictionOrder(record.proposedAtMs(), record.recordSeq(), record.key());
        }

        @Override
        public int compareTo(EvictionOrder other) {
            int c = Long.compare(proposedAtMs, other.proposedAtMs);
            if (c != 0) {
                return c;
            }
            return Long.compare(recordSeq, other.recordSeq);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof EvictionOrder)) {
                return false;
            }
            EvictionOrder that = (EvictionOrder) o;
            return proposedAtMs == that.proposedAtMs && recordSeq == that.recordSeq;
        }

        @Override
        public int hashCode() {
            return Objects.hash(proposedAtMs, recordSeq);
        }
    }
}
