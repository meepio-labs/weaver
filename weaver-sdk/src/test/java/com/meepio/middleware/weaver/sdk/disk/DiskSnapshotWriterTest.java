package com.meepio.middleware.weaver.sdk.disk;

import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DiskSnapshotWriter} 单元测试：验证异步提交在关闭时有限等待落盘、
 * 关闭后拒绝新提交以及 stale 快照被忽略。
 */
class DiskSnapshotWriterTest {
    /** 测试服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder()
            .setNamespace("default").setServiceName("orders").setCluster("default").build();

    /** 提交在线快照后立即关闭：写入器会在关闭等待窗口内完成落盘，重新加载可见 stale 视图。 */
    @Test
    void flushesSubmittedSnapshotOnClose(@TempDir Path tempDir) {
        DiskSnapshotStore store = new DiskSnapshotStore(tempDir, 1024L * 1024L, 10, 60_000L,
                SystemClock.INSTANCE);
        DiskSnapshotWriter writer = new DiskSnapshotWriter(store, 1);
        ServiceViewSnapshot snapshot = ServiceViewSnapshot.of(
                ServiceView.newBuilder().setServiceKey(ORDERS).build(), 7L, 1L, "digest-7");

        writer.submit(snapshot);
        writer.close();

        assertThat(store.stats().writeTotal()).isEqualTo(1L);
        ServiceViewCache cache = new ServiceViewCache();
        store.loadInto(cache, 1);
        ServiceViewSnapshot loaded = cache.get(ORDERS);
        assertThat(loaded).isNotNull();
        assertThat(loaded.isStale()).isTrue();
        assertThat(loaded.version()).isEqualTo(new ViewVersion(7L, 1L));
    }

    /** 关闭后提交被静默忽略，不再产生新的磁盘写入；stale 快照任何时刻都不落盘。 */
    @Test
    void ignoresSubmissionsAfterCloseAndStaleSnapshots(@TempDir Path tempDir) {
        DiskSnapshotStore store = new DiskSnapshotStore(tempDir, 1024L * 1024L, 10, 60_000L,
                SystemClock.INSTANCE);
        DiskSnapshotWriter writer = new DiskSnapshotWriter(store, 1);
        ServiceViewSnapshot stale = ServiceViewSnapshot.staleFromDisk(
                ServiceView.newBuilder().setServiceKey(ORDERS).build(),
                new ViewVersion(9L, 0L), "digest", 1_000L);
        writer.submit(stale);
        writer.submit(null);
        writer.close();
        writer.submit(ServiceViewSnapshot.of(
                ServiceView.newBuilder().setServiceKey(ORDERS).build(), 10L, 0L, "digest"));

        assertThat(writer.isClosed()).isTrue();
        assertThat(store.stats().writeTotal()).isZero();
    }
}
