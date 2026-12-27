package com.meepio.middleware.weaver.testing.clock;

import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.TickSource;

/**
 * 测试用可控虚拟时钟（同时实现 {@link Clock} 与 {@link TickSource}）。
 *
 * <p>用显式 {@link #advance(long)} / {@link #set(long)} 推进时间，验证宽限期、TTL、合并窗口等
 * 时间边界时禁止使用 {@code Thread.sleep}，保证测试确定、快速。</p>
 *
 * <p>并发：所有方法 {@code synchronized}，可在多线程测试中安全推进。</p>
 */
public final class ManualClock implements Clock, TickSource {
    /** 当前墙上时间（毫秒）。 */
    private long nowMs;
    /** 当前单调 tick（毫秒）。 */
    private long tickMs;

    /**
     * @param initialMs 初始时间，墙上时间与 tick 同时设置为该值
     */
    public ManualClock(long initialMs) {
        this.nowMs = initialMs;
        this.tickMs = initialMs;
    }

    @Override
    public synchronized long currentTimeMillis() {
        return nowMs;
    }

    @Override
    public synchronized long tickMillis() {
        return tickMs;
    }

    /**
     * 推进虚拟时间，墙上时间与 tick 同步增加。
     *
     * @param deltaMs 推进量（毫秒），不能为负
     */
    public synchronized void advance(long deltaMs) {
        if (deltaMs < 0L) {
            throw new IllegalArgumentException("deltaMs must be >= 0");
        }
        nowMs += deltaMs;
        tickMs += deltaMs;
    }

    /**
     * 直接把墙上时间设置到指定值（可回拨，用于模拟时钟跳变）；tick 只前进不后退。
     *
     * @param newNowMs 新的墙上时间（毫秒）
     */
    public synchronized void set(long newNowMs) {
        // 计算墙上时间变化量；若回拨（delta<0）则 tick 不减少，保持单调性。
        long delta = newNowMs - nowMs;
        nowMs = newNowMs;
        tickMs += Math.max(0L, delta);
    }
}
