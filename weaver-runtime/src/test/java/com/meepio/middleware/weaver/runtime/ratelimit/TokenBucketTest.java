package com.meepio.middleware.weaver.runtime.ratelimit;

import com.meepio.middleware.weaver.foundation.time.TickSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link TokenBucket} 单测：验证令牌按经过时间补充且不超过容量、非法 permit 被拒绝。
 */
class TokenBucketTest {
    /** 可控刻度时钟，测试中通过修改 tick 字段模拟时间推进。 */
    private static final class FakeTicker implements TickSource {
        /** 当前刻度毫秒数。 */
        long tick;

        /** 返回测试设定的刻度。 */
        @Override
        public long tickMillis() {
            return tick;
        }
    }

    /** 取空后等待 500ms 补满 5 个令牌，长时间等待后容量封顶仍为 10。 */
    @Test
    void refillsByElapsedTimeAndCapsAtCapacity() {
        FakeTicker ticker = new FakeTicker();
        TokenBucket bucket = new TokenBucket(10, 10, ticker);
        assertThat(bucket.tryAcquire(10)).isTrue();
        assertThat(bucket.tryAcquire(1)).isFalse();

        ticker.tick = 500L;
        assertThat(bucket.tryAcquire(5)).isTrue();
        assertThat(bucket.tryAcquire(1)).isFalse();

        ticker.tick = 100_000L;
        assertThat(bucket.tryAcquire(10)).isTrue();
        assertThat(bucket.tryAcquire(1)).isFalse();
    }

    /** 请求 0 个或超过桶容量的令牌直接返回 false。 */
    @Test
    void rejectsInvalidPermits() {
        TokenBucket bucket = new TokenBucket(5, 5, new FakeTicker());
        assertThat(bucket.tryAcquire(0)).isFalse();
        assertThat(bucket.tryAcquire(6)).isFalse();
    }
}
