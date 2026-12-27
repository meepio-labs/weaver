package com.meepio.middleware.weaver.foundation.hlc;

import com.meepio.middleware.weaver.foundation.time.Clock;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link HlcClock} 单测：验证单调性、墙钟推进后逻辑计数归零、observe 远端时钟后
 * 必然推进到远端之后，以及 HLC 相等时按 nodeId tie-break 的确定性排序。
 */
class HlcClockTest {
    /** 可控的假时钟，用于构造墙钟停滞/跳跃场景。 */
    private static final class FakeClock implements Clock {
        /** 当前墙钟毫秒值，测试中可直接修改以模拟时间推进。 */
        long now;

        /** 用给定初始时间构造假时钟。 */
        FakeClock(long now) {
            this.now = now;
        }

        /** 返回测试设定的当前时间。 */
        @Override
        public long currentTimeMillis() {
            return now;
        }
    }

    /** 墙钟停滞时，连续 next 通过递增 logical 保持严格单调。 */
    @Test
    void nextIsMonotonicWhenWallClockStalls() {
        FakeClock clock = new FakeClock(1000L);
        HlcClock hlc = new HlcClock(clock, "node-a");

        Hlc first = hlc.next();
        Hlc second = hlc.next();
        Hlc third = hlc.next();

        assertThat(first.physicalMs()).isEqualTo(1000L);
        assertThat(first.logical()).isEqualTo(0L);
        assertThat(second.logical()).isEqualTo(1L);
        assertThat(third.logical()).isEqualTo(2L);
        assertThat(second.compareTo(first)).isPositive();
        assertThat(third.compareTo(second)).isPositive();
    }

    /** 墙钟向前推进后，logical 重置为 0 而物理时间取新墙钟值。 */
    @Test
    void nextResetsLogicalAfterWallClockAdvances() {
        FakeClock clock = new FakeClock(1000L);
        HlcClock hlc = new HlcClock(clock, "node-a");

        hlc.next();
        hlc.next();
        clock.now = 1500L;
        Hlc advanced = hlc.next();

        assertThat(advanced.physicalMs()).isEqualTo(1500L);
        assertThat(advanced.logical()).isEqualTo(0L);
    }

    /** observe 远端 HLC 后，本地下一次 next 必须严格大于远端（即使本地墙钟落后）。 */
    @Test
    void observeAdvancesPastRemoteEvenWhenLocalWallClockLags() {
        FakeClock clock = new FakeClock(1000L);
        HlcClock hlc = new HlcClock(clock, "node-a");

        hlc.observe(Hlc.of(5000L, 7L, "node-b"));
        Hlc next = hlc.next();

        assertThat(next.physicalMs()).isEqualTo(5000L);
        assertThat(next.logical()).isEqualTo(9L);
        assertThat(next.nodeId()).isEqualTo("node-a");
        assertThat(next.compareTo(Hlc.of(5000L, 7L, "node-b"))).isPositive();
    }

    /** 物理时间相同时，observe 取本地与远端 logical 的最大值，再生成时继续 +1。 */
    @Test
    void observeTakesMaxLogicalOnSamePhysicalMs() {
        FakeClock clock = new FakeClock(1000L);
        HlcClock hlc = new HlcClock(clock, "node-a");
        hlc.next();
        hlc.next(); // local logical = 2 at physical 1000

        hlc.observe(Hlc.of(1000L, 10L, "node-b"));
        Hlc next = hlc.next();

        assertThat(next.physicalMs()).isEqualTo(1000L);
        assertThat(next.logical()).isEqualTo(12L);
    }

    /** 物理时间与 logical 都相同时，按 nodeId 字典序形成确定性全序。 */
    @Test
    void hlcOrderingIsDeterministicByNodeIdTieBreak() {
        Hlc a = Hlc.of(10L, 1L, "node-a");
        Hlc b = Hlc.of(10L, 1L, "node-b");
        assertThat(b.compareTo(a)).isPositive();
        assertThat(a).isNotEqualTo(b);
    }
}
