package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.common.config.RegistryConfig;

import java.util.Objects;

/**
 * 节点级全局主动健康探测策略（不可变值对象）。
 *
 * <p>本类表示节点级全局默认策略与总开关，来自 {@link RegistryConfig}（全局开关 + 默认间隔/超时/阈值/
 * 并发/退避/抖动）；CP 服务级探测策略（{@code ServiceProbePolicy}）存在时按服务覆盖探测类型、路径、
 * 端口、gRPC 服务名、间隔、超时与成功/失败阈值，未配置策略的服务沿用本类默认值。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class GlobalProbePolicy {
    /** 是否启用探测调度。 */
    private final boolean enabled;
    /** 探测基础间隔（毫秒）。 */
    private final long intervalMs;
    /** 单次探测超时（毫秒）。 */
    private final long timeoutMs;
    /** 连续失败判定阈值。 */
    private final int failureThreshold;
    /** 连续成功判定阈值。 */
    private final int successThreshold;
    /** 单节点最大并发探测数。 */
    private final int maxConcurrent;
    /** 探测调度扫描周期（毫秒）。 */
    private final long scanIntervalMs;
    /** 失败指数退避上限（毫秒）。 */
    private final long backoffMaxMs;
    /** 探测间隔抖动百分比（0..100）。 */
    private final int jitterPercent;

    /**
     * 构造探测策略；所有时间参数为正数、阈值与并发为正整数、抖动百分比 0..100。
     *
     * @param enabled          是否启用
     * @param intervalMs       基础探测间隔（毫秒）
     * @param timeoutMs        单次探测超时（毫秒）
     * @param failureThreshold 连续失败阈值
     * @param successThreshold 连续成功阈值
     * @param maxConcurrent    最大并发探测数
     * @param scanIntervalMs   扫描周期（毫秒）
     * @param backoffMaxMs     退避上限（毫秒），不得小于基础间隔
     * @param jitterPercent    抖动百分比（0..100）
     */
    public GlobalProbePolicy(boolean enabled, long intervalMs, long timeoutMs, int failureThreshold,
                             int successThreshold, int maxConcurrent, long scanIntervalMs, long backoffMaxMs,
                             int jitterPercent) {
        if (intervalMs <= 0L) {
            throw new IllegalArgumentException("intervalMs must be positive");
        }
        if (timeoutMs <= 0L) {
            throw new IllegalArgumentException("timeoutMs must be positive");
        }
        if (failureThreshold <= 0) {
            throw new IllegalArgumentException("failureThreshold must be positive");
        }
        if (successThreshold <= 0) {
            throw new IllegalArgumentException("successThreshold must be positive");
        }
        if (maxConcurrent <= 0) {
            throw new IllegalArgumentException("maxConcurrent must be positive");
        }
        if (scanIntervalMs <= 0L) {
            throw new IllegalArgumentException("scanIntervalMs must be positive");
        }
        if (backoffMaxMs < intervalMs) {
            throw new IllegalArgumentException("backoffMaxMs must be >= intervalMs");
        }
        if (jitterPercent < 0 || jitterPercent > 100) {
            throw new IllegalArgumentException("jitterPercent must be between 0 and 100");
        }
        this.enabled = enabled;
        this.intervalMs = intervalMs;
        this.timeoutMs = timeoutMs;
        this.failureThreshold = failureThreshold;
        this.successThreshold = successThreshold;
        this.maxConcurrent = maxConcurrent;
        this.scanIntervalMs = scanIntervalMs;
        this.backoffMaxMs = backoffMaxMs;
        this.jitterPercent = jitterPercent;
    }

    /**
     * 从集中配置构造探测策略。
     *
     * @param config 集中配置，不能为空
     * @return 探测策略
     */
    public static GlobalProbePolicy from(RegistryConfig config) {
        Objects.requireNonNull(config, "config");
        return new GlobalProbePolicy(config.probeEnabled(), config.probeIntervalMs(), config.probeTimeoutMs(),
                config.probeFailureThreshold(), config.probeSuccessThreshold(), config.probeConcurrency(),
                config.probeScanIntervalMs(), config.probeBackoffMaxMs(), config.probeJitterPercent());
    }

    /** @return 是否启用探测调度 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 探测基础间隔（毫秒） */
    public long intervalMs() {
        return intervalMs;
    }

    /** @return 单次探测超时（毫秒） */
    public long timeoutMs() {
        return timeoutMs;
    }

    /** @return 连续失败判定阈值 */
    public int failureThreshold() {
        return failureThreshold;
    }

    /** @return 连续成功判定阈值 */
    public int successThreshold() {
        return successThreshold;
    }

    /** @return 单节点最大并发探测数 */
    public int maxConcurrent() {
        return maxConcurrent;
    }

    /** @return 探测调度扫描周期（毫秒） */
    public long scanIntervalMs() {
        return scanIntervalMs;
    }

    /** @return 失败指数退避上限（毫秒） */
    public long backoffMaxMs() {
        return backoffMaxMs;
    }

    /** @return 探测间隔抖动百分比（0..100） */
    public int jitterPercent() {
        return jitterPercent;
    }
}
