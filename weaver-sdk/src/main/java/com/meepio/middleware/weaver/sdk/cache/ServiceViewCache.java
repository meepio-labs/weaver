package com.meepio.middleware.weaver.sdk.cache;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;

import java.util.concurrent.ConcurrentHashMap;

/**
 * SDK 本地服务视图缓存：按服务键保存“当前连接内”最新已应用的完整视图快照。
 *
 * <p>约束：</p>
 * <ul>
 *   <li>版本只在同一个接入节点、同一条连接内有效；{@link #clear()} 在连接切换/重连时由订阅管理器调用，
 *       确保新连接首帧快照作为新基线，不会拿旧连接版本做去重；</li>
 *   <li>写入采用“严格更新才覆盖”：新快照版本按字典序 {@code (apRev, cpRev)} 必须严格大于当前版本，
 *       旧版本与重复版本直接丢弃；</li>
 *   <li>磁盘缓存加载的 stale 视图只能经 {@link #putStaleIfAbsent} 在缓存为空时写入；
 *       在线快照通过 {@link #putIfNewer} 无条件覆盖 stale 条目（stale 视图不参与版本比较）；</li>
 *   <li>{@link #clearOnline()} 仅清理在线版本，保留 stale 兜底视图直到被首帧在线快照覆盖；
 *       {@link #clear()} 清理全部条目（客户端关闭时使用）。</li>
 *   <li>缓存的快照对象不可变，读取无需加锁。</li>
 * </ul>
 */
public final class ServiceViewCache {
    /** 服务内部键 -> 最新视图快照。 */
    private final ConcurrentHashMap<String, ServiceViewSnapshot> views =
            new ConcurrentHashMap<String, ServiceViewSnapshot>();

    /**
     * 仅当新快照版本严格更新时写入缓存。
     *
     * @param snapshot 待写入快照，不能为空
     * @return true 表示已接受并写入；false 表示版本不新（重复或旧版本）被丢弃
     * @throws IllegalArgumentException 快照为 stale（磁盘兜底视图必须走 {@link #putStaleIfAbsent}）时
     */
    public boolean putIfNewer(final ServiceViewSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        // 安全红线：stale 视图不参与在线版本比较，禁止进入正常写入路径，避免覆盖在线基线或污染 DELTA 基线。
        if (snapshot.isStale()) {
            throw new IllegalArgumentException("stale snapshot must not enter online cache update path");
        }
        final String key = SdkKeys.serviceKeyId(snapshot.serviceKey());
        final boolean[] accepted = new boolean[]{false};
        // compute 保证同一服务的版本比较与写入原子完成，避免并发快照乱序覆盖。
        views.compute(key, (existing, current) -> {
            // 当前为磁盘 stale 兜底视图时：在线快照无条件覆盖（stale 不参与版本比较，跨节点版本无意义）。
            if (current != null && !current.isStale()
                    && snapshot.version().compareTo(current.version()) <= 0) {
                accepted[0] = false;
                return current;
            }
            accepted[0] = true;
            return snapshot;
        });
        return accepted[0];
    }

    /**
     * 写入冷启动磁盘兜底视图：仅接受 stale 快照，且仅当该服务尚无任何缓存条目时生效。
     *
     * <p>保证磁盘旧视图不会覆盖在线首帧快照或同次启动中已加载的更新内容。</p>
     *
     * @param snapshot 磁盘加载的 stale 快照，不能为空
     * @return true 表示已写入；false 表示已有条目而未覆盖
     * @throws IllegalArgumentException 快照为空或不是 stale 视图时
     */
    public boolean putStaleIfAbsent(final ServiceViewSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        if (!snapshot.isStale()) {
            throw new IllegalArgumentException("only stale disk snapshot is allowed in putStaleIfAbsent");
        }
        final String key = SdkKeys.serviceKeyId(snapshot.serviceKey());
        final boolean[] inserted = new boolean[]{false};
        views.compute(key, (existing, current) -> {
            if (current != null) {
                inserted[0] = false;
                return current;
            }
            inserted[0] = true;
            return snapshot;
        });
        return inserted[0];
    }

    /**
     * 读取指定服务的当前缓存视图。
     *
     * @param serviceKey 服务键，不能为空
     * @return 缓存的视图快照；尚未收到基线或已被清空时返回 null
     */
    public ServiceViewSnapshot get(ServiceKey serviceKey) {
        return views.get(SdkKeys.serviceKeyId(serviceKey));
    }

    /**
     * 仅当缓存中仍是给定快照实例时移除该条目。
     *
     * <p>用途：连接切换期间迟到的旧连接快照可能刚写入缓存，调用方在二次确认发现连接代次已变化时，
     * 用本方法回滚自己写入的条目；按对象身份判断，不会误删并发写入的更新版本。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @param snapshot   期望被移除的快照实例，不能为空
     * @return true 表示已移除；false 表示缓存中已不是该实例或不存在
     */
    public boolean removeIfSame(ServiceKey serviceKey, final ServiceViewSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        final String key = SdkKeys.serviceKeyId(serviceKey);
        final boolean[] removed = new boolean[]{false};
        // compute 与 putIfNewer 互斥：只有当前值仍是同一对象引用时才删除，避免误删更新版本。
        views.compute(key, (existing, current) -> {
            if (current == snapshot) {
                removed[0] = true;
                return null;
            }
            return current;
        });
        return removed[0];
    }

    /** 清空全部缓存：客户端关闭或需要完全丢弃本地视图时使用。 */
    public void clear() {
        views.clear();
    }

    /**
     * 清空在线视图但保留 stale 兜底视图：连接建立/重连时调用，丢弃旧连接的版本基线。
     *
     * <p>保留的 stale 条目仅来自冷启动磁盘加载，会在收到新连接首帧在线快照时被无条件覆盖；
     * 已获得过在线基线的服务在重连后不会重新读取磁盘，因此其旧在线视图被清除后不会以 stale 形式回退。</p>
     */
    public void clearOnline() {
        // 使用 removeIf 仅移除在线条目，避免遍历期间并发写入被误删。
        views.entrySet().removeIf(entry -> !entry.getValue().isStale());
    }

    /** @return 当前缓存的服务数量（测试/诊断用） */
    public int size() {
        return views.size();
    }
}
