package com.meepio.middleware.weaver.sdk.support;

import java.util.Random;

/**
 * 指数退避 + 抖动计算器（无状态策略由调用方维护 attempt 计数）。
 *
 * <p>计算公式：{@code delay = min(max, initial * 2^attempt)}，再减去 {@code [0, delay * jitterRatio]}
 * 范围内的随机抖动，保证下限不低于 1ms。抖动用于避免大量客户端在同一时刻重连或拉取快照形成风暴。</p>
 *
 * <p>线程安全：{@link Random} 自身线程安全；配置字段不可变。</p>
 */
public final class Backoff {
    /** 初始退避（毫秒）。 */
    private final long initialMs;
    /** 最大退避（毫秒）。 */
    private final long maxMs;
    /** 抖动比例（0~1），实际延迟落在 {@code [delay*(1-ratio), delay]}。 */
    private final double jitterRatio;
    /** 随机源，测试可注入固定种子或自定义实现。 */
    private final Random random;

    /**
     * 构造退避策略，默认抖动比例 20%。
     *
     * @param initialMs 初始退避，必须为正数
     * @param maxMs     最大退避，必须不小于 initialMs
     */
    public Backoff(long initialMs, long maxMs) {
        this(initialMs, maxMs, 0.2d, new Random());
    }

    /**
     * 完整构造：允许注入抖动比例与随机源，便于测试断言边界。
     *
     * @param initialMs   初始退避
     * @param maxMs       最大退避
     * @param jitterRatio 抖动比例，范围 [0,1)
     * @param random      随机源，不能为空
     */
    public Backoff(long initialMs, long maxMs, double jitterRatio, Random random) {
        if (initialMs <= 0L) {
            throw new IllegalArgumentException("initialMs must be positive");
        }
        if (maxMs < initialMs) {
            throw new IllegalArgumentException("maxMs must be >= initialMs");
        }
        if (jitterRatio < 0.0d || jitterRatio >= 1.0d) {
            throw new IllegalArgumentException("jitterRatio must be in [0,1)");
        }
        if (random == null) {
            throw new IllegalArgumentException("random must not be null");
        }
        this.initialMs = initialMs;
        this.maxMs = maxMs;
        this.jitterRatio = jitterRatio;
        this.random = random;
    }

    /**
     * 计算第 {@code attempt} 次重试（从 0 开始）的等待时间。
     *
     * <p>局部流程：先按指数增长并封顶 -> 计算抖动上限 -> 取随机抖动并从封顶值扣除 ->
     * 保证结果至少 1ms，避免 0 延迟忙循环。</p>
     *
     * @param attempt 重试次数，负数按 0 处理
     * @return 等待毫秒数，范围 {@code [max(1, capped*(1-jitterRatio)), capped]}
     */
    public long delayForAttempt(int attempt) {
        int safeAttempt = Math.max(0, attempt);
        // 指数增长：逐次翻倍，达到 maxMs 后封顶；同时防止 long 溢出。
        long capped = initialMs;
        for (int i = 0; i < safeAttempt && capped < maxMs; i++) {
            if (capped > maxMs / 2L) {
                capped = maxMs;
            } else {
                capped = capped * 2L;
            }
        }
        // 抖动扣减：随机范围 [0, capped*jitterRatio]，让大量客户端错开重试时刻。
        long jitterBound = (long) (capped * jitterRatio);
        long jitter = jitterBound <= 0L ? 0L : (long) (random.nextDouble() * (double) jitterBound);
        return Math.max(1L, capped - jitter);
    }
}
