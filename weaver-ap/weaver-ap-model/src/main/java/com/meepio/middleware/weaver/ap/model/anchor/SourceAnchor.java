package com.meepio.middleware.weaver.ap.model.anchor;

import java.util.Objects;

/**
 * 按 {@code (sourceNodeId, service)} 维度维护的同步锚点。
 * <p>
 * 包含两个独立水位：
 * <ul>
 *   <li>{@code epoch + appliedSeq}：接收端已应用到哪个变更流位置，用于判断增量拉取还是 Gap 补齐；</li>
 *   <li>{@code prunedThroughSeq}：源端已截断到的日志水位，接收端据此清理本地墓碑，
 *       避免日志截断后两端摘要对不上、反复触发快照对齐。</li>
 * </ul>
 * 两个水位都只增不减；{@link #prunedThrough(long)} 对回退请求做 {@code max} 保护。
 */
public final class SourceAnchor {
    /** 源 Discovery 节点 ID。 */
    private final String sourceNodeId;
    /** 当前锚点所属的源节点 epoch；epoch 变化即视为新流，需要重新对齐。 */
    private final long epoch;
    /** 已应用的源变更序号（包含本序号对应的变更）。 */
    private final long appliedSeq;
    /** 源端日志已截断至该序号，接收端可安全清理不大于该水位的墓碑。 */
    private final long prunedThroughSeq;

    /** 构造锚点；appliedSeq 与 prunedThroughSeq 小于 0 时按 0 处理。 */
    public SourceAnchor(String sourceNodeId, long epoch, long appliedSeq, long prunedThroughSeq) {
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("sourceNodeId must not be empty");
        }
        this.sourceNodeId = sourceNodeId;
        this.epoch = epoch;
        this.appliedSeq = Math.max(0L, appliedSeq);
        this.prunedThroughSeq = Math.max(0L, prunedThroughSeq);
    }

    /** 返回源节点 ID。 */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** 返回锚点所属的源 epoch。 */
    public long epoch() {
        return epoch;
    }

    /** 返回已应用的 seq。 */
    public long appliedSeq() {
        return appliedSeq;
    }

    /** 返回源端日志截断水位 prunedThroughSeq。 */
    public long prunedThroughSeq() {
        return prunedThroughSeq;
    }

    /**
     * 推进已应用位置并返回新锚点（不可变对象，不修改当前实例）。
     * epoch 变化由调用方在块级重置时调用，本方法只替换字段。
     */
    public SourceAnchor applied(long newEpoch, long newAppliedSeq) {
        return new SourceAnchor(sourceNodeId, newEpoch, newAppliedSeq, prunedThroughSeq);
    }

    /**
     * 推进日志截断水位；水位不回退（新值小于等于当前值时原样返回 this，减少对象分配）。
     */
    public SourceAnchor prunedThrough(long watermark) {
        long next = Math.max(prunedThroughSeq, watermark);
        if (next == prunedThroughSeq) {
            return this;
        }
        return new SourceAnchor(sourceNodeId, epoch, appliedSeq, next);
    }

    /** 全字段值相等判定。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SourceAnchor)) {
            return false;
        }
        SourceAnchor that = (SourceAnchor) o;
        return epoch == that.epoch && appliedSeq == that.appliedSeq
                && prunedThroughSeq == that.prunedThroughSeq && sourceNodeId.equals(that.sourceNodeId);
    }

    /** 与 {@link #equals(Object)} 一致的全字段哈希。 */
    @Override
    public int hashCode() {
        return Objects.hash(sourceNodeId, epoch, appliedSeq, prunedThroughSeq);
    }

    /** 可读格式：{@code source@epoch:applied/pruned}，用于日志与测试断言。 */
    @Override
    public String toString() {
        return sourceNodeId + "@" + epoch + ":" + appliedSeq + "/" + prunedThroughSeq;
    }
}
