package com.meepio.middleware.weaver.ap.push.coalesce;

/**
 * 轻量脏标记条目：推送队列只保存服务键与版本号，绝不保存完整快照对象。
 * <p>
 * 这样可以避免推送积压时把大量实例视图常驻内存；真正的客户端快照在发送前
 * 才按 (key, apRev, cpRev) 从当前分片状态即时装配。
 */
public final class DirtyEntry<K> {
    /** 服务键。 */
    private final K key;
    /** 该服务待推送的 AP 版本。 */
    private final long apRev;
    /** 该服务待推送的 CP 版本。 */
    private final long cpRev;
    /** 该合并条目的到期时刻（毫秒）。 */
    private final long dueAtMs;

    /** 纯数据构造。 */
    public DirtyEntry(K key, long apRev, long cpRev, long dueAtMs) {
        this.key = key;
        this.apRev = apRev;
        this.cpRev = cpRev;
        this.dueAtMs = dueAtMs;
    }

    /** 返回服务键。 */
    public K key() {
        return key;
    }

    /** 返回 AP 版本。 */
    public long apRev() {
        return apRev;
    }

    /** 返回 CP 版本。 */
    public long cpRev() {
        return cpRev;
    }

    /** 返回到期时刻。 */
    public long dueAtMs() {
        return dueAtMs;
    }
}
