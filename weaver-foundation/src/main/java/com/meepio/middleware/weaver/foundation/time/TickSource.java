package com.meepio.middleware.weaver.foundation.time;

/**
 * 可注入的单调 tick 源（毫秒）。
 *
 * <p>与 {@link Clock} 的区别：墙上时间可能因 NTP 调整回拨，而 tick 源要求单调不回退。
 * 用于定时器、合并窗口、退避等待等"时间间隔"逻辑；业务状态里的过期判定如使用墙上时间，
 * 需要实现方保证时钟漂移在容忍范围内（见设计基线时钟假设）。</p>
 */
public interface TickSource {
    /**
     * 返回单调递增的毫秒 tick。
     *
     * @return 单调毫秒计数，仅在同一 JVM 内可比较
     */
    long tickMillis();
}
