package com.meepio.middleware.weaver.foundation.time;

/**
 * 生产环境默认的 {@link Clock} + {@link TickSource} 实现。
 *
 * <p>无状态单例，可安全跨线程共享。墙上时间直接委托 {@code System.currentTimeMillis()}，
 * 单调 tick 使用 {@code System.nanoTime()} 换算毫秒（只用于间隔度量，不对齐墙上时间）。</p>
 */
public final class SystemClock implements Clock, TickSource {
    /** 全局共享实例；不可构造新实例，避免测试外出现不可控时钟源。 */
    public static final SystemClock INSTANCE = new SystemClock();

    private SystemClock() {
    }

    @Override
    public long currentTimeMillis() {
        // 唯一允许直接调用 System.currentTimeMillis 的生产位置。
        return System.currentTimeMillis();
    }

    @Override
    public long tickMillis() {
        // nanoTime 起点任意，只保证单调；除以 1_000_000 换算为毫秒。
        return System.nanoTime() / 1_000_000L;
    }
}
