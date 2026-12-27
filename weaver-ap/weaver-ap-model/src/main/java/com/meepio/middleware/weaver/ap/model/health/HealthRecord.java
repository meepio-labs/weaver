package com.meepio.middleware.weaver.ap.model.health;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import java.util.Objects;

/**
 * 不可变健康 overlay 记录：某探测节点对某实例给出的健康判断及证据版本。
 * <p>
 * 核心字段说明：
 * <ul>
 *   <li>{@code eventVersion}：该结论生成时的 HLC，是跨探测节点裁决的最新优先依据；</li>
 *   <li>{@code probeEpoch}/{@code probeSeq}：结论所属的探测节点源变更流位置，用于判断
 *       该结论是否早于某个快照 anchor（早于 anchor 的过期结论必须丢弃）；</li>
 *   <li>{@code healthSourceNodeId}：谁是证据的产出方，探测节点失联时按它批量失效。</li>
 * </ul>
 * 健康记录同样不走 Raft，只通过 AP 变更流扩散。
 */
public final class HealthRecord {
    /** 健康结论针对的实例。 */
    private final InstanceKey instanceKey;
    /** 产出该结论的探测节点 ID（健康倔据的来源）。 */
    private final String healthSourceNodeId;
    /** 探测结论：健康 / 不健康 / 未知。 */
    private final HealthStatus status;
    /** 生成该结论时的 HLC 混合逻辑时钟，用于最新优先裁决。 */
    private final Hlc eventVersion;
    /** 该结论在探测节点变更流中的 epoch。 */
    private final long probeEpoch;
    /** 该结论在探测节点变更流中的 seq（只有健康翻转才会递增）。 */
    private final long probeSeq;

    /** 私有构造，统一做必填校验后赋值。 */
    private HealthRecord(InstanceKey instanceKey, String healthSourceNodeId, HealthStatus status,
                         Hlc eventVersion, long probeEpoch, long probeSeq) {
        this.instanceKey = Objects.requireNonNull(instanceKey, "instanceKey");
        if (healthSourceNodeId == null || healthSourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("healthSourceNodeId must not be empty");
        }
        this.healthSourceNodeId = healthSourceNodeId;
        this.status = Objects.requireNonNull(status, "status");
        this.eventVersion = Objects.requireNonNull(eventVersion, "eventVersion");
        this.probeEpoch = probeEpoch;
        this.probeSeq = probeSeq;
    }

    /** 工厂方法：创建一条不可变健康 overlay 记录。 */
    public static HealthRecord of(InstanceKey instanceKey, String healthSourceNodeId, HealthStatus status,
                                  Hlc eventVersion, long probeEpoch, long probeSeq) {
        return new HealthRecord(instanceKey, healthSourceNodeId, status, eventVersion, probeEpoch, probeSeq);
    }

    /** 返回健康结论所属的实例键。 */
    public InstanceKey instanceKey() {
        return instanceKey;
    }

    /** 返回产出该结论的探测节点 ID。 */
    public String healthSourceNodeId() {
        return healthSourceNodeId;
    }

    /** 返回健康结论状态。 */
    public HealthStatus status() {
        return status;
    }

    /** 返回该结论的 HLC 证据版本。 */
    public Hlc eventVersion() {
        return eventVersion;
    }

    /** 返回该结论在源变更流中的 epoch。 */
    public long probeEpoch() {
        return probeEpoch;
    }

    /** 返回该结论在源变更流中的 seq。 */
    public long probeSeq() {
        return probeSeq;
    }

    /** 全字段值相等判定，用于去重与测试断言。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof HealthRecord)) {
            return false;
        }
        HealthRecord that = (HealthRecord) o;
        return probeEpoch == that.probeEpoch && probeSeq == that.probeSeq
                && instanceKey.equals(that.instanceKey)
                && healthSourceNodeId.equals(that.healthSourceNodeId)
                && status == that.status && eventVersion.equals(that.eventVersion);
    }

    /** 与 {@link #equals(Object)} 一致的全字段哈希。 */
    @Override
    public int hashCode() {
        return Objects.hash(instanceKey, healthSourceNodeId, status, eventVersion, probeEpoch, probeSeq);
    }
}
