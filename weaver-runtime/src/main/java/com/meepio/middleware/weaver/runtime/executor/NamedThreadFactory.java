package com.meepio.middleware.weaver.runtime.executor;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 为 Weaver 线程生成稳定、可观测名称的线程工厂。
 *
 * <p>命名格式：{@code prefix-N}（N 从 1 单调递增）。线程名是日志排查、jstack 分析与
 * 线程池隔离检查的基础，禁止使用 JDK 默认 {@code pool-N-thread-M} 名称。</p>
 */
public final class NamedThreadFactory implements ThreadFactory {
    /** 线程名前缀，非空。 */
    private final String prefix;
    /** 是否设置为守护线程；后台调度/推送线程通常为 true，避免阻止 JVM 退出。 */
    private final boolean daemon;
    /** 线程序号生成器，线程安全。 */
    private final AtomicInteger index = new AtomicInteger(1);

    /**
     * @param prefix 线程名前缀，不能为空
     * @param daemon 是否守护线程
     */
    public NamedThreadFactory(String prefix, boolean daemon) {
        if (prefix == null || prefix.isEmpty()) {
            throw new IllegalArgumentException("prefix must not be empty");
        }
        this.prefix = prefix;
        this.daemon = daemon;
    }

    /**
     * 创建命名线程。
     *
     * @param runnable 线程执行体
     * @return 已设置名称与 daemon 属性的新线程
     */
    @Override
    public Thread newThread(Runnable runnable) {
        // 序号在名称中递增，便于区分同一线程池中的不同线程。
        Thread thread = new Thread(runnable, prefix + "-" + index.getAndIncrement());
        thread.setDaemon(daemon);
        return thread;
    }
}
