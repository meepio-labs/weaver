package com.meepio.middleware.weaver.sdk.support;

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link Backoff} 单元测试：指数增长、封顶、抖动区间与非法参数。
 */
class BackoffTest {
    /** 关闭抖动后延迟应严格按指数翻倍并封顶。 */
    @Test
    void growsExponentiallyWithoutJitter() {
        Backoff backoff = new Backoff(100L, 400L, 0.0d, new Random(1L));

        assertThat(backoff.delayForAttempt(0)).isEqualTo(100L);
        assertThat(backoff.delayForAttempt(1)).isEqualTo(200L);
        assertThat(backoff.delayForAttempt(2)).isEqualTo(400L);
        assertThat(backoff.delayForAttempt(3)).isEqualTo(400L);
        assertThat(backoff.delayForAttempt(100)).isEqualTo(400L);
        assertThat(backoff.delayForAttempt(-5)).isEqualTo(100L);
    }

    /** 开启抖动后结果落在 [capped*(1-ratio), capped] 且不小于 1ms。 */
    @Test
    void appliesJitterWithinBounds() {
        Backoff backoff = new Backoff(100L, 400L, 0.2d, new Random(7L));

        for (int attempt = 0; attempt < 10; attempt++) {
            long capped = Math.min(400L, 100L << Math.min(attempt, 10));
            long delay = backoff.delayForAttempt(attempt);
            assertThat(delay).isBetween((long) Math.floor(capped * 0.8d), capped);
        }
    }

    /** 极小初始值与高抖动比例下仍保证至少 1ms，避免零延迟忙循环。 */
    @Test
    void neverReturnsZeroOrNegativeDelay() {
        Backoff backoff = new Backoff(1L, 1L, 0.99d, new Random(2L));

        for (int attempt = 0; attempt < 50; attempt++) {
            assertThat(backoff.delayForAttempt(attempt)).isGreaterThanOrEqualTo(1L);
        }
    }

    /** 非法构造参数应立即失败。 */
    @Test
    void rejectsInvalidArguments() {
        assertThatThrownBy(() -> new Backoff(0L, 10L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(100L, 50L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(10L, 20L, -0.1d, new Random()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(10L, 20L, 1.0d, new Random()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(10L, 20L, 0.2d, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
