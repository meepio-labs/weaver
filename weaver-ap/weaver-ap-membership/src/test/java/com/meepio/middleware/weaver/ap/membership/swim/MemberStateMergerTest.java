package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberRecord;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link MemberStateMerger} 单测：覆盖 SWIM 裁决全部红线——同代次严重度优先、
 * 高 incarnation refute、驱逐取消条件以及 upEpoch 优先级。
 */
class MemberStateMergerTest {
    /** 测试节点 ID。 */
    private static final String NODE = "node-b";

    /** 同代次合并按严重度 DEAD > SUSPECT > ALIVE，且与合并顺序无关。 */
    @Test
    void sameGenerationMergesBySeverityDeadOverSuspectOverAlive() {
        MemberRecord alive = new MemberRecord(NODE, 1L, 0L, MemberStatus.ALIVE);
        MemberRecord suspect = new MemberRecord(NODE, 1L, 0L, MemberStatus.SUSPECT);
        MemberRecord dead = new MemberRecord(NODE, 1L, 0L, MemberStatus.DEAD);

        assertThat(MemberStateMerger.merge(alive, suspect)).isEqualTo(suspect);
        assertThat(MemberStateMerger.merge(suspect, alive)).isEqualTo(suspect);
        assertThat(MemberStateMerger.merge(suspect, dead)).isEqualTo(dead);
        assertThat(MemberStateMerger.merge(dead, alive)).isEqualTo(dead);
    }

    /** 更高 incarnation 的 ALIVE 可以覆盖 SUSPECT/DEAD，并取消已排期的驱逐任务。 */
    @Test
    void higherIncarnationAliveRefutesSuspectAndDead() {
        MemberRecord dead = new MemberRecord(NODE, 1L, 0L, MemberStatus.DEAD);
        MemberRecord suspect = new MemberRecord(NODE, 1L, 1L, MemberStatus.SUSPECT);
        MemberRecord alive = new MemberRecord(NODE, 1L, 2L, MemberStatus.ALIVE);

        assertThat(MemberStateMerger.merge(dead, suspect)).isEqualTo(suspect);
        assertThat(MemberStateMerger.merge(suspect, alive)).isEqualTo(alive);
        assertThat(MemberStateMerger.cancelsScheduledEviction(dead, alive)).isTrue();
    }

    /** 低代次、同代次或非 ALIVE 证据均不能取消 DEAD 驱逐任务。 */
    @Test
    void lowerGenerationOrNonAliveCannotCancelEviction() {
        MemberRecord dead = new MemberRecord(NODE, 1L, 5L, MemberStatus.DEAD);
        assertThat(MemberStateMerger.merge(dead, new MemberRecord(NODE, 1L, 4L, MemberStatus.ALIVE)))
                .isEqualTo(dead);
        assertThat(MemberStateMerger.cancelsScheduledEviction(dead,
                new MemberRecord(NODE, 1L, 5L, MemberStatus.ALIVE))).isFalse();
        assertThat(MemberStateMerger.cancelsScheduledEviction(dead,
                new MemberRecord(NODE, 1L, 6L, MemberStatus.SUSPECT))).isFalse();
        assertThat(MemberStateMerger.cancelsScheduledEviction(
                new MemberRecord(NODE, 1L, 5L, MemberStatus.SUSPECT),
                new MemberRecord(NODE, 1L, 6L, MemberStatus.ALIVE))).isFalse();
    }

    /** 更高 upEpoch 无条件胜出，即使其 incarnation 数值更小。 */
    @Test
    void higherUpEpochWinsOverIncarnation() {
        MemberRecord oldUp = new MemberRecord(NODE, 1L, 99L, MemberStatus.ALIVE);
        MemberRecord newUp = new MemberRecord(NODE, 2L, 0L, MemberStatus.SUSPECT);
        assertThat(MemberStateMerger.merge(oldUp, newUp)).isEqualTo(newUp);
        assertThat(MemberStateMerger.merge(newUp, oldUp)).isEqualTo(newUp);
    }
}
