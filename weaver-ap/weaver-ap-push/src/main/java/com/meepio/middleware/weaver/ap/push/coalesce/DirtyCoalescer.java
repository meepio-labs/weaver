package com.meepio.middleware.weaver.ap.push.coalesce;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 脏标记合并窗口：把窗口内同一服务键的多次变更合并为最新版本，
 * 直到 {@link #drainDue(long)} 取出时才真正装配客户端快照。
 * <p>
 * 设计用途：服务发版或大规模实例上下线时，同一服务在几十毫秒内会产生大量 apRev 推进；
 * 若每次变更都立即推送会造成推送风暴。这里只记录轻量版本标记（apRev/cpRev），
 * 合并窗口到期后每个 key 只产出一条 {@link DirtyEntry}，快照装配与推送由下游按去重后的版本执行。
 * <p>
 * 并发：所有方法 synchronized，可由变更线程和推送定时线程并发调用。
 */
public final class DirtyCoalescer<K> {
    /** 合并窗口长度（毫秒）：首次标记时间 + windowMs 即到期时刻。 */
    private final long windowMs;
    /** 等待推送的 key → 合并后的待处理标记。 */
    private final Map<K, Pending<K>> pending = new HashMap<K, Pending<K>>();

    /** 构造合并器并校验窗口非负（0 表示不合并，立即到期）。 */
    public DirtyCoalescer(long windowMs) {
        if (windowMs < 0L) {
            throw new IllegalArgumentException("windowMs must be >= 0");
        }
        this.windowMs = windowMs;
    }

    /**
     * 标记某个 key 有脏数据：
     * <ul>
     *   <li>首次标记：记录版本并设置到期时间为 {@code nowMs + windowMs}；</li>
     *   <li>已存在：取 apRev/cpRev 的较大值更新（版本只增不减），到期时间保持首次标记不变，
     *       保证频繁变更不会无限推迟推送（滞回保障最大延迟）。</li>
     * </ul>
     */
    public synchronized void mark(K key, long apRev, long cpRev, long nowMs) {
        Pending<K> existing = pending.get(key);
        if (existing == null) {
            pending.put(key, new Pending<K>(key, apRev, cpRev, nowMs + windowMs));
        } else if (apRev >= existing.apRev && cpRev >= existing.cpRev) {
            existing.apRev = apRev;
            existing.cpRev = cpRev;
        } else {
            existing.apRev = Math.max(existing.apRev, apRev);
            existing.cpRev = Math.max(existing.cpRev, cpRev);
        }
    }

    /**
     * 取出所有已到期（{@code nowMs >= dueAtMs}）的合并条目并从待处理表移除。
     * 返回列表按 HashMap 遍历顺序，没有业务排序含义。
     */
    public synchronized List<DirtyEntry<K>> drainDue(long nowMs) {
        List<DirtyEntry<K>> result = new ArrayList<DirtyEntry<K>>();
        List<K> drained = new ArrayList<K>();
        for (Map.Entry<K, Pending<K>> entry : pending.entrySet()) {
            Pending<K> p = entry.getValue();
            if (nowMs >= p.dueAtMs) {
                result.add(new DirtyEntry<K>(p.key, p.apRev, p.cpRev, p.dueAtMs));
                drained.add(entry.getKey());
            }
        }
        for (K key : drained) {
            pending.remove(key);
        }
        return result;
    }

    /** 当前仍在等待推送的 key 数量，用于监控与测试。 */
    public synchronized int pendingCount() {
        return pending.size();
    }

    /** 内部可变待处理条目：记录合并后的版本与到期时刻。 */
    private static final class Pending<K> {
        /** 服务键。 */
        final K key;
        /** 合并后的最大 AP 版本。 */
        long apRev;
        /** 合并后的最大 CP 版本。 */
        long cpRev;
        /** 到期时刻（毫秒），drain 时据此判断是否可推送。 */
        final long dueAtMs;

        /** 构造待处理条目。 */
        Pending(K key, long apRev, long cpRev, long dueAtMs) {
            this.key = key;
            this.apRev = apRev;
            this.cpRev = cpRev;
            this.dueAtMs = dueAtMs;
        }
    }
}
