package com.meepio.middleware.weaver.sdk.cache;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServiceViewCache} 单元测试：版本严格递增才覆盖、对象身份回滚与清理语义。
 */
class ServiceViewCacheTest {
    /** 默认服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder()
            .setNamespace("default").setServiceName("orders").setCluster("default").build();

    /** 更新版本被接受，重复与旧版本被拒绝且不覆盖当前值。 */
    @Test
    void acceptsOnlyStrictlyNewerSnapshots() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot v1 = snapshot(ORDERS, 1L, 0L);
        ServiceViewSnapshot v2 = snapshot(ORDERS, 2L, 0L);
        ServiceViewSnapshot v2Duplicate = snapshot(ORDERS, 2L, 0L);
        ServiceViewSnapshot v1Again = snapshot(ORDERS, 1L, 0L);
        ServiceViewSnapshot v2Cp1 = snapshot(ORDERS, 2L, 1L);

        assertThat(cache.putIfNewer(v1)).isTrue();
        assertThat(cache.get(ORDERS)).isSameAs(v1);
        assertThat(cache.putIfNewer(v2)).isTrue();
        assertThat(cache.putIfNewer(v2Duplicate)).isFalse();
        assertThat(cache.putIfNewer(v1Again)).isFalse();
        assertThat(cache.get(ORDERS)).isSameAs(v2);

        // 字典序 (apRev, cpRev)：同 apRev 下 cpRev 更大视为更新。
        assertThat(cache.putIfNewer(v2Cp1)).isTrue();
        assertThat(cache.get(ORDERS)).isSameAs(v2Cp1);
        assertThat(cache.size()).isEqualTo(1);
    }

    /** 不同服务互不影响，各自维护版本基线。 */
    @Test
    void keepsIndependentStatePerService() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceKey payments = ServiceKey.newBuilder()
                .setNamespace("default").setServiceName("payments").setCluster("default").build();
        ServiceViewSnapshot ordersSnapshot = snapshot(ORDERS, 5L, 0L);
        ServiceViewSnapshot paymentsSnapshot = snapshot(payments, 1L, 0L);

        assertThat(cache.putIfNewer(ordersSnapshot)).isTrue();
        assertThat(cache.putIfNewer(paymentsSnapshot)).isTrue();

        assertThat(cache.get(ORDERS)).isSameAs(ordersSnapshot);
        assertThat(cache.get(payments)).isSameAs(paymentsSnapshot);
        assertThat(cache.size()).isEqualTo(2);
    }

    /** removeIfSame 仅在缓存仍是同一对象引用时移除，避免误删并发写入的新版本。 */
    @Test
    void removeIfSameOnlyRemovesIdenticalInstance() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot first = snapshot(ORDERS, 1L, 0L);
        ServiceViewSnapshot second = snapshot(ORDERS, 2L, 0L);
        cache.putIfNewer(first);

        // 不同实例（即便版本相同）不应删除当前缓存。
        assertThat(cache.removeIfSame(ORDERS, snapshot(ORDERS, 1L, 0L))).isFalse();
        assertThat(cache.get(ORDERS)).isSameAs(first);

        cache.putIfNewer(second);
        // 迟到的旧快照回滚：当前已是 second，移除 first 无效果。
        assertThat(cache.removeIfSame(ORDERS, first)).isFalse();
        assertThat(cache.get(ORDERS)).isSameAs(second);

        assertThat(cache.removeIfSame(ORDERS, second)).isTrue();
        assertThat(cache.get(ORDERS)).isNull();
    }

    /** clear 清空全部服务视图，模拟连接切换后丢弃旧版本基线。 */
    @Test
    void clearDropsAllVersions() {
        ServiceViewCache cache = new ServiceViewCache();
        cache.putIfNewer(snapshot(ORDERS, 10L, 0L));

        cache.clear();

        assertThat(cache.size()).isZero();
        assertThat(cache.get(ORDERS)).isNull();
        // 清空后连接内版本基线重新开始，任意版本都可作为新基线写入。
        assertThat(cache.putIfNewer(snapshot(ORDERS, 1L, 0L))).isTrue();
    }

    /** stale 磁盘兜底视图只能通过 putStaleIfAbsent 进入缓存，禁止走在线更新路径参与版本比较。 */
    @Test
    void rejectsStaleSnapshotOnOnlineUpdatePath() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot stale = stale(ORDERS, 100L, 0L);

        assertThatThrownBy(() -> cache.putIfNewer(stale))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(cache.get(ORDERS)).isNull();
    }

    /** 在线首帧快照无条件覆盖 stale 视图，即使 stale 记录的版本更大（跨节点版本不可比较）。 */
    @Test
    void onlineSnapshotAlwaysOverridesStaleRegardlessOfVersion() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot stale = stale(ORDERS, 100L, 50L);
        ServiceViewSnapshot online = snapshot(ORDERS, 1L, 0L);

        assertThat(cache.putStaleIfAbsent(stale)).isTrue();
        assertThat(cache.get(ORDERS)).isSameAs(stale);
        // 相同版本也应为 true：stale 不参与版本比较。
        assertThat(cache.putIfNewer(online)).isTrue();
        assertThat(cache.get(ORDERS)).isSameAs(online);
        assertThat(cache.get(ORDERS).isStale()).isFalse();
    }

    /** putStaleIfAbsent 不覆盖已有条目，也不接受非 stale 快照。 */
    @Test
    void putStaleIfAbsentOnlyInsertsIntoEmptySlot() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot online = snapshot(ORDERS, 1L, 0L);
        assertThatThrownBy(() -> cache.putStaleIfAbsent(online))
                .isInstanceOf(IllegalArgumentException.class);

        cache.putIfNewer(online);
        assertThat(cache.putStaleIfAbsent(stale(ORDERS, 9L, 0L))).isFalse();
        assertThat(cache.get(ORDERS)).isSameAs(online);
    }

    /** clearOnline 仅移除旧连接在线视图，保留冷启动 stale 兜底；clear 才全部清理。 */
    @Test
    void clearOnlineKeepsStaleButDropsOnlineEntries() {
        ServiceViewCache cache = new ServiceViewCache();
        ServiceViewSnapshot stale = stale(ORDERS, 5L, 0L);
        cache.putStaleIfAbsent(stale);

        cache.clearOnline();
        assertThat(cache.get(ORDERS)).isSameAs(stale);

        cache.putIfNewer(snapshot(ORDERS, 1L, 0L));
        cache.clearOnline();
        assertThat(cache.get(ORDERS)).isNull();
        assertThat(cache.size()).isZero();
    }

    /** stale 快照禁止参与版本比较（isNewerThan 直接抛异常）。 */
    @Test
    void staleSnapshotCannotCompareVersion() {
        ServiceViewSnapshot online = snapshot(ORDERS, 5L, 0L);
        ServiceViewSnapshot stale = stale(ORDERS, 5L, 0L);

        assertThatThrownBy(() -> stale.isNewerThan(online))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> online.isNewerThan(stale))
                .isInstanceOf(IllegalStateException.class);
    }

    /** 构造指定版本的空服务视图快照。 */
    private static ServiceViewSnapshot snapshot(ServiceKey serviceKey, long apRev, long cpRev) {
        return ServiceViewSnapshot.of(ServiceView.newBuilder().setServiceKey(serviceKey).build(),
                apRev, cpRev, "digest");
    }

    /** 构造标记为 stale 的磁盘兜底快照。 */
    private static ServiceViewSnapshot stale(ServiceKey serviceKey, long apRev, long cpRev) {
        return ServiceViewSnapshot.staleFromDisk(ServiceView.newBuilder().setServiceKey(serviceKey).build(),
                new com.meepio.middleware.weaver.foundation.version.ViewVersion(apRev, cpRev), "digest", 1_000L);
    }
}
