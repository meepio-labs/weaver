package com.meepio.middleware.weaver.ap.model.change;

import java.util.Objects;

/**
 * 源变更流位置标识 {@code (epoch, seq)}。
 * <p>
 * 语义：
 * <ul>
 *   <li>{@code epoch}：源 Discovery 节点启动时生成的新纪元，节点重启后一定变大；</li>
 *   <li>{@code seq}：同一 epoch 内单调递增，只在状态迁移事件时分配。</li>
 * </ul>
 * 比较规则先比 epoch 再比 seq。对端只要发现 epoch 变化，就必须视为全新流，重置本地 applied 位置。
 */
public final class ChangeId implements Comparable<ChangeId> {
    /** 源节点启动纪元，重启后单调变大，用来隔离旧流残留。 */
    private final long epoch;
    /** 纪元内状态迁移事件的单调序号。 */
    private final long seq;

    /** 构造并校验 epoch、seq 均非负（0 表示尚未产生任何事件）。 */
    public ChangeId(long epoch, long seq) {
        if (epoch < 0L || seq < 0L) {
            throw new IllegalArgumentException("epoch/seq must be non-negative");
        }
        this.epoch = epoch;
        this.seq = seq;
    }

    /** 返回纪元值。 */
    public long epoch() {
        return epoch;
    }

    /** 返回纪元内序号。 */
    public long seq() {
        return seq;
    }

    /** 判断两个 ChangeId 是否属于同一个节点启动纪元。 */
    public boolean sameEpoch(ChangeId other) {
        return epoch == other.epoch;
    }

    /** 先比较 epoch 再比较 seq，实现变更流位置的全序。 */
    @Override
    public int compareTo(ChangeId other) {
        int cmp = Long.compare(epoch, other.epoch);
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(seq, other.seq);
    }

    /** epoch 与 seq 均相等才视为同一个流位置。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ChangeId)) {
            return false;
        }
        ChangeId changeId = (ChangeId) o;
        return epoch == changeId.epoch && seq == changeId.seq;
    }

    /** 与 {@link #equals(Object)} 一致的哈希。 */
    @Override
    public int hashCode() {
        return Objects.hash(epoch, seq);
    }

    /** 输出未转义的 {@code (epoch,seq)}，便于日志与断言排查。 */
    @Override
    public String toString() {
        return "(" + epoch + "," + seq + ")";
    }
}
