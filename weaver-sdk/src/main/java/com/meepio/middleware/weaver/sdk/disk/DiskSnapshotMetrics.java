package com.meepio.middleware.weaver.sdk.disk;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 磁盘快照缓存的进程内计数器（线程安全，无锁原子累加）。
 *
 * <p>SDK 不依赖 observability 模块，本类只做计数累加，并通过 {@link #snapshot()} 暴露不可变统计值，
 * 由接入方决定如何上报到外部指标系统。指标命名口径见 {@link DiskSnapshotStats}。</p>
 */
final class DiskSnapshotMetrics {
    /** 成功读取并加载的缓存文件数。 */
    private final AtomicLong readTotal = new AtomicLong();
    /** 成功写入的缓存文件数。 */
    private final AtomicLong writeTotal = new AtomicLong();
    /** 校验失败/格式损坏被删除的文件数。 */
    private final AtomicLong corruptTotal = new AtomicLong();
    /** 因 TTL/服务数/字节上限被淘汰删除的文件数。 */
    private final AtomicLong evictTotal = new AtomicLong();
    /** 对外返回 stale 视图的次数。 */
    private final AtomicLong staleViewServedTotal = new AtomicLong();
    /** 对外返回 stale 视图时的最大缓存年龄（毫秒，单调不减）。 */
    private final AtomicLong maxStaleViewAgeMs = new AtomicLong();

    /** 记录一次成功读取并加载。 */
    void recordRead() {
        readTotal.incrementAndGet();
    }

    /** 记录一次成功写入。 */
    void recordWrite() {
        writeTotal.incrementAndGet();
    }

    /** 记录一次损坏文件并删除。 */
    void recordCorrupt() {
        corruptTotal.incrementAndGet();
    }

    /** 记录一次因过期/配额被淘汰删除。 */
    void recordEvict() {
        evictTotal.incrementAndGet();
    }

    /**
     * 记录一次 stale 视图对外返回，并更新历史最大年龄。
     *
     * @param ageMs 视图年龄（毫秒），负数按 0 处理
     */
    void recordStaleViewServed(long ageMs) {
        staleViewServedTotal.incrementAndGet();
        long safeAge = Math.max(0L, ageMs);
        // CAS 更新最大值：保证并发下不会把更大年龄覆盖成更小值。
        for (;;) {
            long current = maxStaleViewAgeMs.get();
            if (safeAge <= current || maxStaleViewAgeMs.compareAndSet(current, safeAge)) {
                return;
            }
        }
    }

    /** @return 当前计数的不可变快照 */
    DiskSnapshotStats snapshot() {
        return new DiskSnapshotStats(readTotal.get(), writeTotal.get(), corruptTotal.get(),
                evictTotal.get(), staleViewServedTotal.get(), maxStaleViewAgeMs.get());
    }
}
