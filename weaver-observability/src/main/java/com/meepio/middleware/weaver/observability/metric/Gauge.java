package com.meepio.middleware.weaver.observability.metric;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 进程内瞬时值指标（Gauge）：支持直接设置、增减与读取当前值。
 *
 * <p>用于队列深度、当前成员数、待补拉 peer 数、分片缓存大小等可升可降的状态量；
 * 计数器场景请使用 {@link Counter}，避免 Gauge 被误用于需要单调累计的 SLO 统计。</p>
 *
 * <p>线程安全：底层使用 {@link AtomicLong}，可并发读写。</p>
 *
 * @since 0.1.0
 */
public final class Gauge {
    /** 当前值。 */
    private final AtomicLong value = new AtomicLong(0L);

    /** 直接设置当前值（允许下降）。 */
    public void set(long newValue) {
        value.set(newValue);
    }

    /** 在当前值基础上累加增量（可为负）。 */
    public void add(long delta) {
        value.addAndGet(delta);
    }

    /** @return 当前值 */
    public long get() {
        return value.get();
    }
}
