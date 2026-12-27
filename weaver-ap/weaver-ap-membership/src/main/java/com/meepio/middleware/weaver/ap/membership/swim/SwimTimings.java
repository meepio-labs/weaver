package com.meepio.middleware.weaver.ap.membership.swim;

/**
 * 冻结的 SWIM 时间参数基线（设计文档 §5）：
 * <ul>
 *   <li>探测失败 → SUSPECT；</li>
 *   <li>SUSPECT 持续满 3s → 判定 DEAD；</li>
 *   <li>DEAD 谣言传播窗口 6s，到期后不再传播该死亡证据。</li>
 * </ul>
 * 参数通过对象注入而不是写死在领域逻辑里，便于混沌测试与不同网络环境调参。
 */
public final class SwimTimings {
    /** 默认 SUSPECT 超时：3 秒内未收到反驳则升级为 DEAD。 */
    public static final long DEFAULT_SUSPECT_TIMEOUT_MS = 3_000L;
    /** 默认 DEAD 谣言传播保留窗口：6 秒。 */
    public static final long DEFAULT_DEAD_GOSSIP_WINDOW_MS = 6_000L;

    /** 实际使用的 SUSPECT 超时（毫秒）。 */
    private final long suspectTimeoutMs;
    /** 实际使用的 DEAD 谣言传播窗口（毫秒）。 */
    private final long deadGossipWindowMs;

    /** 构造并校验参数：suspectTimeout 必须为正，deadGossipWindow 允许为 0（表示不传播）。 */
    public SwimTimings(long suspectTimeoutMs, long deadGossipWindowMs) {
        if (suspectTimeoutMs <= 0L || deadGossipWindowMs < 0L) {
            throw new IllegalArgumentException("invalid SWIM timings");
        }
        this.suspectTimeoutMs = suspectTimeoutMs;
        this.deadGossipWindowMs = deadGossipWindowMs;
    }

    /** 返回默认参数实例。 */
    public static SwimTimings defaults() {
        return new SwimTimings(DEFAULT_SUSPECT_TIMEOUT_MS, DEFAULT_DEAD_GOSSIP_WINDOW_MS);
    }

    /** 返回 SUSPECT 超时毫秒数。 */
    public long suspectTimeoutMs() {
        return suspectTimeoutMs;
    }

    /** 返回 DEAD 谣言传播窗口毫秒数。 */
    public long deadGossipWindowMs() {
        return deadGossipWindowMs;
    }
}
