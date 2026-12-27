package com.meepio.middleware.weaver.ap.membership.member;

import java.util.Objects;

/**
 * 不可变 SWIM 成员记录：成员故障检测的裁决输入。
 * <p>
 * 关键区分：{@code upEpoch} 与 {@code incarnation} 是 SWIM 成员视图的代次字段，
 * 与 AP 变更流的 {@code epoch} 完全独立——前者用于成员生死裁决，后者用于变更流纪元隔离，
 * 两者不能混用或相互递推。
 * <p>
 * 状态裁决优先级（见 {@link com.meepio.middleware.weaver.ap.membership.swim.MemberStateMerger}）：
 * 更高 {@code (upEpoch, incarnation)} 胜出；同代次内按严重度 {@code DEAD > SUSPECT > ALIVE} 合并；
 * 节点恢复必须通过递增 incarnation 发布 ALIVE 来反驳 SUSPECT/DEAD。
 */
public final class MemberRecord {
    /** 成员节点 ID。 */
    private final String nodeId;
    /** SWIM upEpoch：成员关系代次，按加入/重启周期推进。 */
    private final long upEpoch;
    /** SWIM incarnation：同一 upEpoch 内的逻辑版本，用于反驳怀疑与死亡。 */
    private final long incarnation;
    /** 成员当前状态：ALIVE / SUSPECT / DEAD。 */
    private final MemberStatus status;

    /** 构造并校验 nodeId 非空、status 非空。 */
    public MemberRecord(String nodeId, long upEpoch, long incarnation, MemberStatus status) {
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        this.nodeId = nodeId;
        this.upEpoch = upEpoch;
        this.incarnation = incarnation;
        this.status = Objects.requireNonNull(status, "status");
    }

    /** 返回节点 ID。 */
    public String nodeId() {
        return nodeId;
    }

    /** 返回 upEpoch。 */
    public long upEpoch() {
        return upEpoch;
    }

    /** 返回 incarnation。 */
    public long incarnation() {
        return incarnation;
    }

    /** 返回当前成员状态。 */
    public MemberStatus status() {
        return status;
    }

    /** 保持同代次、仅替换状态的不可变副本。 */
    public MemberRecord withStatus(MemberStatus newStatus) {
        return new MemberRecord(nodeId, upEpoch, incarnation, newStatus);
    }

    /**
     * 构造“更高 incarnation + ALIVE”的自我反驳记录：被怀疑或死亡的成员通过提升 incarnation
     * 来覆盖集群中同代次较严重的 SUSPECT/DEAD 证据（同代次普通 ALIVE 无法反驳）。
     */
    public MemberRecord refuteWithHigherIncarnation() {
        return new MemberRecord(nodeId, upEpoch, incarnation + 1L, MemberStatus.ALIVE);
    }

    /** 全字段值相等判定。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MemberRecord)) {
            return false;
        }
        MemberRecord that = (MemberRecord) o;
        return upEpoch == that.upEpoch && incarnation == that.incarnation
                && nodeId.equals(that.nodeId) && status == that.status;
    }

    /** 与 {@link #equals(Object)} 一致的全字段哈希。 */
    @Override
    public int hashCode() {
        return Objects.hash(nodeId, upEpoch, incarnation, status);
    }

    /** 可读格式：{@code node@up=x/inc=y:STATUS}，用于日志与测试断言。 */
    @Override
    public String toString() {
        return nodeId + "@up=" + upEpoch + "/inc=" + incarnation + ":" + status;
    }
}
