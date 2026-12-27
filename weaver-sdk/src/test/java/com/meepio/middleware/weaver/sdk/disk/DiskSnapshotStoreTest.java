package com.meepio.middleware.weaver.sdk.disk;

import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DiskSnapshotStore} 单元测试：覆盖原子落盘与重新加载、损坏/协议版本不匹配自动删除、
 * TTL 过期、服务数与字节预算淘汰、stale 标记与统计指标。
 */
class DiskSnapshotStoreTest {
    /** 测试用可推进时钟。 */
    private final MutableClock clock = new MutableClock(1_000L);

    /** 写入后由新存储实例加载：视图必须标记 stale、来源 DISK、保留版本与写入时间。 */
    @Test
    void writesAndLoadsSnapshotAsStale(@TempDir Path tempDir) throws Exception {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceKey orders = serviceKey("orders");

        assertThat(store.write(snapshot(orders, 3L, 4L), 1)).isTrue();
        assertThat(listFiles(tempDir)).hasSize(1);
        assertThat(store.stats().writeTotal()).isEqualTo(1L);

        DiskSnapshotStore reloaded = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceViewCache cache = new ServiceViewCache();
        reloaded.loadInto(cache, 1);

        ServiceViewSnapshot loaded = cache.get(orders);
        assertThat(loaded).isNotNull();
        assertThat(loaded.isStale()).isTrue();
        assertThat(loaded.source()).isEqualTo(ServiceViewSnapshot.Source.DISK);
        assertThat(loaded.version()).isEqualTo(new ViewVersion(3L, 4L));
        assertThat(loaded.wroteAtMs()).isEqualTo(1_000L);
        assertThat(loaded.viewDigest()).isEqualTo("digest");
        assertThat(reloaded.stats().readTotal()).isEqualTo(1L);
        assertThat(reloaded.stats().corruptTotal()).isZero();
    }

    /** 校验和被篡改的文件在加载时被判损坏、自动删除并计入 corruptTotal。 */
    @Test
    void deletesCorruptedFileOnLoad(@TempDir Path tempDir) throws Exception {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceKey orders = serviceKey("orders");
        assertThat(store.write(snapshot(orders, 1L, 0L), 1)).isTrue();
        Path file = singleFile(tempDir);
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length - 1] = (byte) (bytes[bytes.length - 1] ^ 0xFF);
        Files.write(file, bytes);

        DiskSnapshotStore reloaded = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceViewCache cache = new ServiceViewCache();
        reloaded.loadInto(cache, 1);

        assertThat(cache.get(orders)).isNull();
        assertThat(reloaded.stats().corruptTotal()).isEqualTo(1L);
        assertThat(Files.exists(file)).isFalse();
    }

    /** 协议版本不匹配的文件按不兼容损坏处理：删除、忽略，不注入缓存。 */
    @Test
    void deletesFileWithMismatchedProtocolVersion(@TempDir Path tempDir) throws Exception {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceKey orders = serviceKey("orders");
        assertThat(store.write(snapshot(orders, 1L, 0L), 1)).isTrue();
        Path file = singleFile(tempDir);

        DiskSnapshotStore reloaded = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceViewCache cache = new ServiceViewCache();
        reloaded.loadInto(cache, 2);

        assertThat(cache.get(orders)).isNull();
        assertThat(reloaded.stats().corruptTotal()).isEqualTo(1L);
        assertThat(Files.exists(file)).isFalse();
    }

    /** 超过 TTL 的缓存文件加载时被删除并计入淘汰，不进入缓存。 */
    @Test
    void evictsExpiredFilesByTtl(@TempDir Path tempDir) throws Exception {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 10, 50L);
        ServiceKey orders = serviceKey("orders");
        assertThat(store.write(snapshot(orders, 1L, 0L), 1)).isTrue();
        Path file = singleFile(tempDir);
        // 推进到刚好超过 TTL：now - wroteAtMs > cacheTtlMs。
        clock.now = 1_000L + 51L;

        DiskSnapshotStore reloaded = newStore(tempDir, 1024L * 1024L, 10, 50L);
        ServiceViewCache cache = new ServiceViewCache();
        reloaded.loadInto(cache, 1);

        assertThat(cache.get(orders)).isNull();
        assertThat(reloaded.stats().evictTotal()).isEqualTo(1L);
        assertThat(Files.exists(file)).isFalse();
    }

    /** 超出服务数上限时按写入时间最旧优先淘汰。 */
    @Test
    void evictsOldestServiceBeyondMaxServices(@TempDir Path tempDir) throws Exception {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 2, 60_000L);
        ServiceKey orders = serviceKey("orders");
        ServiceKey payments = serviceKey("payments");
        ServiceKey inventory = serviceKey("inventory");

        clock.now = 1_000L;
        assertThat(store.write(snapshot(orders, 1L, 0L), 1)).isTrue();
        clock.now = 2_000L;
        assertThat(store.write(snapshot(payments, 1L, 0L), 1)).isTrue();
        clock.now = 3_000L;
        assertThat(store.write(snapshot(inventory, 1L, 0L), 1)).isTrue();

        assertThat(store.stats().evictTotal()).isEqualTo(1L);
        assertThat(listFiles(tempDir)).hasSize(2);

        DiskSnapshotStore reloaded = newStore(tempDir, 1024L * 1024L, 2, 60_000L);
        ServiceViewCache cache = new ServiceViewCache();
        reloaded.loadInto(cache, 1);
        assertThat(cache.get(orders)).isNull();
        assertThat(cache.get(payments)).isNotNull();
        assertThat(cache.get(inventory)).isNotNull();
    }

    /** 超出总字节预算时持续淘汰最旧文件，最终目录总大小不超过上限。 */
    @Test
    void evictsOldestFilesBeyondMaxCacheBytes(@TempDir Path tempDir) throws Exception {
        final long maxBytes = 1_024L;
        DiskSnapshotStore store = newStore(tempDir, maxBytes, 100, 60_000L);
        for (int i = 0; i < 10; i++) {
            clock.now = 1_000L + i;
            assertThat(store.write(snapshot(serviceKey("svc-" + i), 1L, 0L), 1)).isTrue();
        }

        List<Path> files = listFiles(tempDir);
        assertThat(store.stats().evictTotal()).isPositive();
        assertThat(files.size()).isLessThan(10);
        long totalBytes = 0L;
        for (Path file : files) {
            totalBytes += Files.size(file);
        }
        assertThat(totalBytes).isLessThanOrEqualTo(maxBytes);

        // 重新加载也满足服务数预算且不抛异常。
        ServiceViewCache cache = new ServiceViewCache();
        newStore(tempDir, maxBytes, 100, 60_000L).loadInto(cache, 1);
        assertThat(cache.size()).isEqualTo(files.size());
    }

    /** stale 快照禁止写回磁盘；stale 返回次数与最大年龄按口径计数。 */
    @Test
    void rejectsStaleWriteAndRecordsStaleViewServed(@TempDir Path tempDir) {
        DiskSnapshotStore store = newStore(tempDir, 1024L * 1024L, 10, 60_000L);
        ServiceKey orders = serviceKey("orders");
        ServiceViewSnapshot stale = ServiceViewSnapshot.staleFromDisk(
                ServiceView.newBuilder().setServiceKey(orders).build(),
                new ViewVersion(5L, 0L), "digest", 900L);

        assertThatThrownBy(() -> store.write(stale, 1))
                .isInstanceOf(IllegalArgumentException.class);

        store.recordStaleViewServed(900L);
        store.recordStaleViewServed(950L);
        DiskSnapshotStats stats = store.stats();
        assertThat(stats.staleViewServedTotal()).isEqualTo(2L);
        assertThat(stats.maxStaleViewAgeMs()).isEqualTo(100L);
    }

    /** 扫描正式文件：仅统计 .wsnap 文件。 */
    private static List<Path> listFiles(Path dir) throws IOException {
        List<Path> files = new ArrayList<Path>();
        if (!Files.isDirectory(dir)) {
            return files;
        }
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*.wsnap")) {
            for (Path file : stream) {
                files.add(file);
            }
        }
        return files;
    }

    /** 断言目录内恰好一个 .wsnap 文件并返回。 */
    private static Path singleFile(Path dir) throws IOException {
        List<Path> files = listFiles(dir);
        assertThat(files).hasSize(1);
        return files.get(0);
    }

    /** 用当前测试时钟构造存储。 */
    private DiskSnapshotStore newStore(Path dir, long maxBytes, int maxServices, long ttlMs) {
        return new DiskSnapshotStore(dir, maxBytes, maxServices, ttlMs, clock);
    }

    /** 构造指定服务键。 */
    private static ServiceKey serviceKey(String serviceName) {
        return ServiceKey.newBuilder()
                .setNamespace("default")
                .setServiceName(serviceName)
                .setCluster("default")
                .build();
    }

    /** 构造在线服务视图快照。 */
    private static ServiceViewSnapshot snapshot(ServiceKey key, long apRev, long cpRev) {
        return ServiceViewSnapshot.of(ServiceView.newBuilder().setServiceKey(key).build(),
                apRev, cpRev, "digest");
    }

    /** 可手动推进的测试时钟。 */
    private static final class MutableClock implements Clock {
        private long now;

        private MutableClock(long initial) {
            this.now = initial;
        }

        @Override
        public long currentTimeMillis() {
            return now;
        }
    }
}
