package com.meepio.middleware.weaver.foundation.hlc;

import java.util.Objects;

/**
 * 混合逻辑时钟（HLC）值：{@code (physicalMs, logical, nodeId)}。
 *
 * <p>用于 AP 链路跨节点事件的冲突裁决（LWW）：先比较物理时间，再比较逻辑计数，
 * 最后用 nodeId 字典序做确定性 tie-break，保证任意节点对同一对事件的胜负判断一致。
 * 不可变值对象，可安全共享。</p>
 *
 * <p>注意：HLC 只能提供"最终一致的取舍"，依赖节点时钟漂移有界的假设（见设计 §4.5 / §17），
 * 业务不能依赖它做强一致互斥判断。</p>
 */
public final class Hlc implements Comparable<Hlc> {
    /** 物理时间分量（毫秒），来自注入的 {@code Clock}，可能受时钟回拨影响。 */
    private final long physicalMs;
    /** 同一物理毫秒内的逻辑递增计数；物理时间前进时归零，保证单调。 */
    private final long logical;
    /** 产生该 HLC 的节点 ID，作为物理时间与逻辑计数都相等时的确定性 tie-break。 */
    private final String nodeId;

    private Hlc(long physicalMs, long logical, String nodeId) {
        // nodeId 是裁决 key 的最后一级，必须非空，否则排序结果不可判定。
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        this.physicalMs = physicalMs;
        // 负逻辑计数没有语义，钳制为 0。
        this.logical = Math.max(0L, logical);
        this.nodeId = nodeId;
    }

    /**
     * 构造 HLC 值。
     *
     * @param physicalMs 物理毫秒时间
     * @param logical    逻辑计数（负数会被钳制为 0）
     * @param nodeId     生成节点 ID，不能为空
     * @return 不可变 HLC 值
     */
    public static Hlc of(long physicalMs, long logical, String nodeId) {
        return new Hlc(physicalMs, logical, nodeId);
    }

    /** @return 物理时间分量（毫秒） */
    public long physicalMs() {
        return physicalMs;
    }

    /** @return 逻辑计数分量 */
    public long logical() {
        return logical;
    }

    /** @return 生成节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /**
     * 按 {@code physicalMs -> logical -> nodeId} 三级字典序比较，结果与节点无关且稳定。
     */
    @Override
    public int compareTo(Hlc other) {
        // 第一级：物理时间。
        int cmp = Long.compare(physicalMs, other.physicalMs);
        if (cmp != 0) {
            return cmp;
        }
        // 第二级：同物理时间内的逻辑计数。
        cmp = Long.compare(logical, other.logical);
        if (cmp != 0) {
            return cmp;
        }
        // 第三级：节点 ID 字典序，保证跨节点确定性。
        return nodeId.compareTo(other.nodeId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Hlc)) {
            return false;
        }
        Hlc hlc = (Hlc) o;
        return physicalMs == hlc.physicalMs && logical == hlc.logical && nodeId.equals(hlc.nodeId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(physicalMs, logical, nodeId);
    }

    @Override
    public String toString() {
        return physicalMs + ":" + logical + ":" + nodeId;
    }
}
