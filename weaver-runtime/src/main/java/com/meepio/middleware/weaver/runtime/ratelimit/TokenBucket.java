package com.meepio.middleware.weaver.runtime.ratelimit;

import com.meepio.middleware.weaver.foundation.time.TickSource;

/**
 * 非阻塞令牌桶，由可注入的 {@link TickSource} 驱动补充令牌。
 *
 * <p>用途：接入节点本地限流（单服务/单连接实例数、注册/心跳/查询速率、快照并发等）。
 * 注意：本地令牌桶只是节点级近似控制，不是全局精确配额；全局配额必须由 CP 策略层预校验。</p>
 *
 * <p>并发：所有配额状态由实例锁保护；{@link #tryAcquire(long)} 不做任何等待，
 * 返回 false 由调用方映射为 {@code RATE_LIMITED} 或降级。</p>
 */
public final class TokenBucket {
    /** 桶容量（最大可积累令牌数），也限制单次获取上限。 */
    private final long capacity;
    /** 每秒补充令牌速率。 */
    private final long refillPerSecond;
    /** 单调 tick 源，用于计算经过时间。 */
    private final TickSource tickSource;
    /** 当前可用令牌数。 */
    private long available;
    /** 上次补充令牌时的 tick 毫秒值。 */
    private long lastTick;

    /**
     * @param capacity        桶容量，正整数
     * @param refillPerSecond 每秒补充速率，正整数
     * @param tickSource      单调 tick 源，不能为空
     */
    public TokenBucket(long capacity, long refillPerSecond,
                       TickSource tickSource) {
        if (capacity <= 0L || refillPerSecond <= 0L) {
            throw new IllegalArgumentException("capacity and refillPerSecond must be positive");
        }
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
        this.tickSource = java.util.Objects.requireNonNull(tickSource, "tickSource");
        // 初始满桶，允许启动瞬间的突发流量。
        this.available = capacity;
        this.lastTick = tickSource.tickMillis();
    }

    /**
     * 尝试获取指定数量令牌，不阻塞。
     *
     * <p>流程：非法/超桶容量请求直接拒绝 -> 按经过 tick 补桶 -> 令牌足够则扣减并返回 true，
     * 不足则返回 false（不扣减、不排队）。</p>
     *
     * @param permits 请求令牌数，必须为正数且不超过桶容量
     * @return 获取成功 true
     */
    public synchronized boolean tryAcquire(long permits) {
        // 非正数或单次超过桶容量没有意义（永远无法满足），直接拒绝。
        if (permits <= 0L || permits > capacity) {
            return false;
        }
        refill();
        // 不足时不等待，由调用方决定拒绝或降级。
        if (available < permits) {
            return false;
        }
        available -= permits;
        return true;
    }

    /**
     * 根据 tick 经过时间补充令牌。
     *
     * <p>局部流程：计算 elapsed（负数钳制为 0）-> 更新 lastTick -> 按速率换算新增令牌 ->
     * 不超过桶容量上界。</p>
     */
    private void refill() {
        long now = tickSource.tickMillis();
        // tick 源理论上单调；防御性处理回退为 0 经过时间。
        long elapsed = Math.max(0L, now - lastTick);
        if (elapsed == 0L) {
            return;
        }
        lastTick = now;
        // 先乘后除，避免毫秒级小数速率被截断为 0。
        long added = (elapsed * refillPerSecond) / 1_000L;
        if (added > 0L) {
            available = Math.min(capacity, available + added);
        }
    }
}
