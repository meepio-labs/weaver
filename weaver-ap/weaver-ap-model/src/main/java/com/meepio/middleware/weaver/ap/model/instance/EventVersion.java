package com.meepio.middleware.weaver.ap.model.instance;

import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import java.util.Objects;

/**
 * 跨源 LWW 事件版本：{@code (physicalMs, logical, sourceNodeId, tombstoneFlag)}。
 *
 * <p>裁决规则（设计 §4.5）：按物理时间 -> 逻辑计数 -> 来源节点 ID 依次比较；
 * 墓碑标志只在前面所有分量完全相等时才参与比较，且墓碑（true）胜过活记录（false），
 * 用于避免"删除与并发更新同版本时旧数据复活"。该版本不等同于同步顺序的 {@code (epoch, seq)}：
 * {@code (epoch, seq)} 只用于同一 source 内的有序同步，跨 source 冲突由本版本决定。</p>
 *
 * <p>不可变值对象。</p>
 */
public final class EventVersion implements Comparable<EventVersion> {
    /** 物理时间分量（毫秒），来自生成事件的节点 HLC。 */
    private final long physicalMs;
    /** 逻辑计数分量，保证同物理毫秒内单调。 */
    private final long logical;
    /** 生成该版本的来源节点 ID，作为同时间戳时的确定性 tie-break。 */
    private final String sourceNodeId;
    /** 是否为删除墓碑版本；仅在完全相同的前序分量下才使墓碑胜出。 */
    private final boolean tombstone;

    private EventVersion(long physicalMs, long logical, String sourceNodeId, boolean tombstone) {
        // 来源节点 ID 是 tie-break 最后一级，必须非空。
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("sourceNodeId must not be empty");
        }
        this.physicalMs = physicalMs;
        this.logical = Math.max(0L, logical);
        this.sourceNodeId = sourceNodeId;
        this.tombstone = tombstone;
    }

    /**
     * 直接构造版本。
     *
     * @param physicalMs   物理毫秒
     * @param logical      逻辑计数（负数钳制为 0）
     * @param sourceNodeId 来源节点 ID，非空
     * @param tombstone    是否墓碑
     * @return 不可变版本
     */
    public static EventVersion of(long physicalMs, long logical, String sourceNodeId, boolean tombstone) {
        return new EventVersion(physicalMs, logical, sourceNodeId, tombstone);
    }

    /**
     * 从 HLC 值构造事件版本。
     *
     * @param hlc       HLC 值
     * @param tombstone 是否墓碑
     * @return 对应事件版本
     */
    public static EventVersion from(Hlc hlc, boolean tombstone) {
        return new EventVersion(hlc.physicalMs(), hlc.logical(), hlc.nodeId(), tombstone);
    }

    /** @return 物理毫秒分量 */
    public long physicalMs() {
        return physicalMs;
    }

    /** @return 逻辑计数分量 */
    public long logical() {
        return logical;
    }

    /** @return 来源节点 ID */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** @return 是否墓碑版本 */
    public boolean tombstone() {
        return tombstone;
    }

    /** @return 去掉墓碑标志后对应的 HLC 值，用于 observe 远端时钟 */
    public Hlc toHlc() {
        return Hlc.of(physicalMs, logical, sourceNodeId);
    }

    /**
     * 四级比较：物理时间 -> 逻辑计数 -> 来源节点 ID -> 墓碑标志。
     * 墓碑只在完全平局时胜出（Boolean.compare(false, true) = -1，即 true 更大）。
     */
    @Override
    public int compareTo(EventVersion other) {
        int cmp = Long.compare(physicalMs, other.physicalMs);
        if (cmp != 0) {
            return cmp;
        }
        cmp = Long.compare(logical, other.logical);
        if (cmp != 0) {
            return cmp;
        }
        cmp = sourceNodeId.compareTo(other.sourceNodeId);
        if (cmp != 0) {
            return cmp;
        }
        // 前序分量完全相同：墓碑版本视为更大，防止删除被同版本更新覆盖。
        return Boolean.compare(tombstone, other.tombstone);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof EventVersion)) {
            return false;
        }
        EventVersion that = (EventVersion) o;
        return physicalMs == that.physicalMs && logical == that.logical
                && tombstone == that.tombstone && sourceNodeId.equals(that.sourceNodeId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(physicalMs, logical, sourceNodeId, tombstone);
    }

    @Override
    public String toString() {
        return physicalMs + ":" + logical + ":" + sourceNodeId + (tombstone ? ":D" : ":L");
    }
}
