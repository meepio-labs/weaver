package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;

/**
 * SWIM 成员状态变化监听器：把成员故障检测结果与 AP 源生命周期解耦。
 * <p>
 * 关键边界（设计文档 §5）：SUSPECT 只通知状态变化，<b>不会</b>触发 onSourceDead 或驱逐；
 * 只有 DEAD 才通知 onSourceDead；DEAD 宽限期到期且仍为 DEAD 才通知 onSourceEvictionDue。
 */
public interface SwimListener {
    /**
     * 成员状态发生变化（诊断/指标用）；默认空实现。
     *
     * @param member   变化后的成员状态
     * @param previous 变化前状态；{@code null} 表示首次发现该成员
     */
    default void onMemberStatusChanged(MemberState member, MemberStatus previous) {
    }

    /** 成员升级为 DEAD：可在此触发变更同步与告警，但不驱逐实例。 */
    default void onSourceDead(MemberState member) {
    }

    /** DEAD 宽限期到期且二次校验仍为 DEAD：执行源下线驱逐。 */
    default void onSourceEvictionDue(MemberState member) {
    }

    /** 成员以更高 incarnation 恢复 ALIVE：取消待执行驱逐并触发恢复快照对齐。 */
    default void onSourceRecovered(MemberState member) {
    }
}

