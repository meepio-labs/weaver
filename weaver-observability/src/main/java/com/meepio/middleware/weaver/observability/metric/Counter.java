package com.meepio.middleware.weaver.observability.metric;

import java.util.concurrent.atomic.LongAdder;

/**
 * 最小计数器抽象，使 AP/CP 业务代码不依赖任何具体指标实现（Micrometer/Prometheus 等）。
 *
 * <p>实现使用 {@link LongAdder}，在高并发热点路径（推送帧计数、日志截断计数）上
 * 比 AtomicLong 有更好的写性能；{@link #get()} 为最终一致读，适合监控采样。</p>
 */
public final class Counter {
    /** 无锁高并发累加器。 */
    private final LongAdder adder = new LongAdder();

    /** 计数 +1。 */
    public void increment() {
        adder.increment();
    }

    /**
     * 增加指定计数。
     *
     * @param delta 增量，可为负数（用于测试或修正）
     */
    public void add(long delta) {
        adder.add(delta);
    }

    /** @return 当前累计值（非强一致快照） */
    public long get() {
        return adder.sum();
    }
}
