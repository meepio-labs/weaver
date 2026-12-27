package com.meepio.middleware.weaver.sdk.disk;

/**
 * SDK 磁盘快照缓存的计数器快照（不可变值对象）。
 *
 * <p>对应设计基线 §10.4 约定的 SDK 侧指标口径（由调用方桥接到外部指标系统）：</p>
 * <ul>
 *   <li>{@code readTotal} → {@code sdk_snapshot_cache_read_total}；</li>
 *   <li>{@code writeTotal} → {@code sdk_snapshot_cache_write_total}；</li>
 *   <li>{@code corruptTotal} → {@code sdk_snapshot_cache_corrupt_total}；</li>
 *   <li>{@code evictTotal} → {@code sdk_snapshot_cache_evict_total}；</li>
 *   <li>{@code staleViewServedTotal} → {@code sdk_stale_view_served_total}；</li>
 *   <li>{@code maxStaleViewAgeMs} → {@code sdk_stale_view_age_ms} 的历史最大值。</li>
 * </ul>
 */
public final class DiskSnapshotStats {
    /** 成功读取并加载的缓存文件数。 */
    private final long readTotal;
    /** 成功写入的缓存文件数。 */
    private final long writeTotal;
    /** 校验失败/格式损坏被删除的文件数。 */
    private final long corruptTotal;
    /** 因 TTL/服务数/字节上限被淘汰删除的文件数。 */
    private final long evictTotal;
    /** 对外返回 stale 视图的次数。 */
    private final long staleViewServedTotal;
    /** 对外返回 stale 视图时的最大缓存年龄（毫秒）。 */
    private final long maxStaleViewAgeMs;

    /**
     * 构造不可变计数器快照。
     *
     * @param readTotal             读取成功数
     * @param writeTotal            写入成功数
     * @param corruptTotal          损坏文件数
     * @param evictTotal            淘汰文件数
     * @param staleViewServedTotal  stale 视图返回次数
     * @param maxStaleViewAgeMs     stale 视图最大年龄（毫秒）
     */
    DiskSnapshotStats(long readTotal, long writeTotal, long corruptTotal, long evictTotal,
                      long staleViewServedTotal, long maxStaleViewAgeMs) {
        this.readTotal = readTotal;
        this.writeTotal = writeTotal;
        this.corruptTotal = corruptTotal;
        this.evictTotal = evictTotal;
        this.staleViewServedTotal = staleViewServedTotal;
        this.maxStaleViewAgeMs = maxStaleViewAgeMs;
    }

    /**
     * 创建全零统计值：磁盘缓存未启用时返回给调用方，避免返回 null 增加判空负担。
     *
     * @return 所有计数均为 0 的统计快照
     */
    public static DiskSnapshotStats empty() {
        return new DiskSnapshotStats(0L, 0L, 0L, 0L, 0L, 0L);
    }

    /** @return 成功读取并加载的缓存文件数 */
    public long readTotal() {
        return readTotal;
    }

    /** @return 成功写入的缓存文件数 */
    public long writeTotal() {
        return writeTotal;
    }

    /** @return 校验失败/格式损坏被删除的文件数 */
    public long corruptTotal() {
        return corruptTotal;
    }

    /** @return 因 TTL/服务数/字节上限被淘汰删除的文件数 */
    public long evictTotal() {
        return evictTotal;
    }

    /** @return 对外返回 stale 视图的次数 */
    public long staleViewServedTotal() {
        return staleViewServedTotal;
    }

    /** @return 对外返回 stale 视图时的最大缓存年龄（毫秒） */
    public long maxStaleViewAgeMs() {
        return maxStaleViewAgeMs;
    }

    @Override
    public String toString() {
        return "DiskSnapshotStats{readTotal=" + readTotal + ", writeTotal=" + writeTotal
                + ", corruptTotal=" + corruptTotal + ", evictTotal=" + evictTotal
                + ", staleViewServedTotal=" + staleViewServedTotal
                + ", maxStaleViewAgeMs=" + maxStaleViewAgeMs + "}";
    }
}
