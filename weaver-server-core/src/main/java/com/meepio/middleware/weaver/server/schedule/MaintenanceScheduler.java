package com.meepio.middleware.weaver.server.schedule;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Discovery Node 后台维护调度器：周期驱动会话宽限期清理（fast path）与 TTL 兜底扫描（slow path）。
 *
 * <p>为什么需要独立调度器：</p>
 * <ul>
 *   <li>{@code ApEngine} 本身是纯内存状态机，不持有线程；会话断流后的宽限期到期删除和静默失联的
 *       TTL 兜底必须由宿主进程周期触发；</li>
 *   <li>宽限期只有 3s，因此使用独立的更短扫描周期（{@code graceSweepIntervalMs}，默认 1s），
 *       与 15s 的 TTL 扫描分频执行，避免 TTL 扫描周期过长导致断连清理明显延迟；</li>
 *   <li>扫描线程只调用 {@code ApEngine} 的清理方法，不执行 RPC、网络发送或磁盘 IO，满足分片线程不阻塞红线。</li>
 * </ul>
 *
 * <p>容错：每次扫描单独捕获 {@link RuntimeException}，单次异常不会取消后续周期任务；
 * 调度线程使用守护线程，不阻止 JVM 在异常场景退出。</p>
 */
public final class MaintenanceScheduler {
    /** AP 状态机门面：宽限期与 TTL 清理的实际执行者。 */
    private final ApEngine engine;
    /** 全局配置：扫描周期全部来自这里。 */
    private final RegistryConfig config;
    /** 防止重复启动/停止的幂等开关。 */
    private final AtomicBoolean started = new AtomicBoolean(false);
    /** 单线程调度器：两个周期任务共享，保证不会并发执行清理造成不必要竞争。 */
    private ScheduledExecutorService scheduler;

    /**
     * @param engine AP 状态机门面，不能为空
     * @param config 全局配置，不能为空
     */
    public MaintenanceScheduler(ApEngine engine, RegistryConfig config) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.config = Objects.requireNonNull(config, "config");
    }

    /**
     * 启动周期维护任务；幂等，重复调用无效果。
     *
     * <p>任务拆分：</p>
     * <ol>
     *   <li>宽限期扫描：固定延迟 {@code graceSweepIntervalMs}，删除宽限期已到期的断连会话实例；</li>
     *   <li>TTL 兜底扫描：固定延迟 {@code ttlScanIntervalMs}，清理长时间无心跳的会话实例。</li>
     * </ol>
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(
                new NamedThreadFactory("weaver-session-maintenance", true));
        long graceInterval = config.graceSweepIntervalMs();
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                try {
                    engine.expireDisconnectGrace();
                } catch (RuntimeException ignored) {
                    // 单次失败不影响后续周期扫描；错误指标在后续可观测性批次接入。
                }
            }
        }, graceInterval, graceInterval, TimeUnit.MILLISECONDS);
        long ttlInterval = config.ttlScanIntervalMs();
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                try {
                    engine.expireSessionTtl();
                } catch (RuntimeException ignored) {
                    // 同上：周期任务必须保持存活，避免兜底清理静默失效。
                }
            }
        }, ttlInterval, ttlInterval, TimeUnit.MILLISECONDS);
    }

    /**
     * 停止调度器并中断等待中的周期任务；幂等。
     */
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    /**
     * 立即执行一次宽限期清理（供嵌入式装配或测试手动驱动，不受调度周期影响）。
     *
     * @return 实际删除的实例数
     */
    public int sweepGraceNow() {
        return engine.expireDisconnectGrace();
    }

    /**
     * 立即执行一次 TTL 兜底扫描（供嵌入式装配或测试手动驱动）。
     *
     * @return 实际删除的实例数
     */
    public int sweepTtlNow() {
        return engine.expireSessionTtl();
    }
}
