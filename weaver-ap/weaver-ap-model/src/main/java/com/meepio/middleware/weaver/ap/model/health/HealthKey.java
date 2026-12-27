package com.meepio.middleware.weaver.ap.model.health;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import java.util.Objects;

/**
 * 健康 overlay 的复合主键：{@code (instanceKey, healthSourceNodeId)}。
 * <p>
 * 健康结论按“探测节点”分别保存，而不是按实例只存一条。这样多个节点同时探测同一实例时，
 * 每条结论都保留自己的 HLC 证据，最终由 {@link HealthConvergence} 按 HLC + 节点 ID 裁决胜者；
 * 同时某个探测节点下线（SWIM DEAD 或 epoch 变化）时，可以精确地只清理该节点产出的 overlay。
 * <p>
 * 实现 {@link Comparable} 是为了让 {@code PersistentMap} 中健康 map 的迭代顺序稳定，
 * 从而保证摘要（digest）与快照序列化结果可复现。
 */
public final class HealthKey implements Comparable<HealthKey> {
    /** 健康结论所属的实例。 */
    private final InstanceKey instanceKey;
    /** 产出这条健康结论的探测节点 ID，同时作为 HLC 相等时的裁决 tie-break 字段。 */
    private final String healthSourceNodeId;

    /** 私有构造：统一由 {@link #of} 校验非空参数后创建。 */
    private HealthKey(InstanceKey instanceKey, String healthSourceNodeId) {
        this.instanceKey = Objects.requireNonNull(instanceKey, "instanceKey");
        if (healthSourceNodeId == null || healthSourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("healthSourceNodeId must not be empty");
        }
        this.healthSourceNodeId = healthSourceNodeId;
    }

    /** 工厂方法：构造一个健康 overlay 主键。 */
    public static HealthKey of(InstanceKey instanceKey, String healthSourceNodeId) {
        return new HealthKey(instanceKey, healthSourceNodeId);
    }

    /** 返回该健康结论所属的实例键。 */
    public InstanceKey instanceKey() {
        return instanceKey;
    }

    /** 返回产出该健康结论的探测节点 ID。 */
    public String healthSourceNodeId() {
        return healthSourceNodeId;
    }

    /**
     * 字典序比较：先比实例键，再比探测节点 ID。
     * 顺序本身没有业务含义，只用于持久化 Map 的确定性遍历与查找。
     */
    @Override
    public int compareTo(HealthKey other) {
        int cmp = instanceKey.compareTo(other.instanceKey);
        if (cmp != 0) {
            return cmp;
        }
        return healthSourceNodeId.compareTo(other.healthSourceNodeId);
    }

    /** 基于实例键与探测节点 ID 的值相等判定。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof HealthKey)) {
            return false;
        }
        HealthKey that = (HealthKey) o;
        return instanceKey.equals(that.instanceKey) && healthSourceNodeId.equals(that.healthSourceNodeId);
    }

    /** 与 {@link #equals(Object)} 一致的哈希实现。 */
    @Override
    public int hashCode() {
        return Objects.hash(instanceKey, healthSourceNodeId);
    }
}
