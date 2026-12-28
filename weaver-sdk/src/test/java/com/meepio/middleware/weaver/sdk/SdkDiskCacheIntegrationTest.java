package com.meepio.middleware.weaver.sdk;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotStats;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServerTestSupport;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SDK 本地磁盘快照缓存端到端集成测试：连接真实 in-process Discovery Node，
 * 验证在线快照异步落盘、冷启动 stale 加载、allowStaleOnStartup 开关语义、
 * 监听器不接收 stale 视图，以及在线首帧快照无条件覆盖 stale 视图。
 */
class SdkDiskCacheIntegrationTest {
    /** 单次异步等待上限（秒）。 */
    private static final long AWAIT_SECONDS = 5L;
    /** 测试服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder().setGroup("default")
            .setNamespace("default").setServiceName("orders").build();

    /** 当前 in-process 服务端名称。 */
    private String serverName;
    /** 当前启动的服务端，允许测试中途替换。 */
    private DiscoveryNodeServer server;
    /** 当前被测客户端。 */
    private WeaverClient client;

    /** 启动一个空状态 in-process 服务端。 */
    @BeforeEach
    void setUp() {
        startServer("node-disk-e2e", 1L);
    }

    /** 释放客户端与服务端资源。 */
    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.stop();
        }
    }

    /**
     * 在线快照写入磁盘；进程重启后允许 stale 时能从磁盘加载兜底视图，
     * 且 stale 视图只通过 getServiceView 可见、绝不通过订阅监听器回调下发；
     * allowStaleOnStartup=false 时不加载任何 stale 视图。
     */
    @Test
    void persistsOnlineSnapshotAndLoadsStaleOnlyWhenAllowed(@TempDir Path cacheDir) throws Exception {
        client = newClient(cacheDir, false);
        BlockingQueue<ServiceViewSnapshot> received = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        assertThat(client.register(Collections.singletonList(registration("10.0.0.1", 8080)))
                .get(0).getAccepted()).isTrue();
        ServiceViewSnapshot online = awaitSnapshot(received, 1);
        assertThat(online.isStale()).isFalse();

        // 关闭客户端会有限等待待写快照落盘；未启用磁盘缓存时默认不产生任何写入，这里已显式配置目录。
        client.close();
        DiskSnapshotStats writeStats = client.diskCacheStats();
        assertThat(writeStats.writeTotal()).isGreaterThanOrEqualTo(1L);

        // 模拟控制面不可达（同一客户端不调用 start）：allowStale=true 时构造阶段加载 stale 兜底。
        WeaverClient staleClient = newClient(cacheDir, true);
        try {
            ServiceViewSnapshot stale = staleClient.getServiceView(ORDERS);
            assertThat(stale).isNotNull();
            assertThat(stale.isStale()).isTrue();
            assertThat(stale.source()).isEqualTo(ServiceViewSnapshot.Source.DISK);
            assertThat(stale.instances()).hasSize(1);
            assertThat(stale.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
            assertThat(stale.wroteAtMs()).isPositive();
            assertThat(staleClient.diskCacheStats().readTotal()).isEqualTo(1L);

            // 订阅监听器绝不能收到 stale 兜底视图：只允许在线首帧快照进入回调链路。
            BlockingQueue<ServiceViewSnapshot> staleReceived = new LinkedBlockingQueue<ServiceViewSnapshot>();
            staleClient.subscribe(ORDERS, snapshot -> staleReceived.offer(snapshot));
            Thread.sleep(200L);
            assertThat(staleReceived).isEmpty();

            // stale 视图对外返回计数与最大陈旧年龄应被记录。
            DiskSnapshotStats staleStats = staleClient.diskCacheStats();
            assertThat(staleStats.staleViewServedTotal()).isEqualTo(1L);
            assertThat(staleStats.maxStaleViewAgeMs()).isGreaterThanOrEqualTo(0L);
        } finally {
            staleClient.close();
        }

        // 未显式允许 stale：即使配置了同一缓存目录，启动阶段也不得加载任何旧视图。
        WeaverClient noStaleClient = newClient(cacheDir, false);
        try {
            assertThat(noStaleClient.getServiceView(ORDERS)).isNull();
            assertThat(noStaleClient.diskCacheStats().readTotal()).isZero();
        } finally {
            noStaleClient.close();
        }
    }

    /**
     * 在线首帧快照无条件覆盖 stale 视图：即使新连接的在线版本比磁盘记录的旧版本更小
     * （跨节点版本不可比较），也必须用在线视图替换并把 stale 标记清除。
     */
    @Test
    void onlineSnapshotOverridesStaleEvenWithLowerVersion(@TempDir Path cacheDir) throws Exception {
        client = newClient(cacheDir, false);
        BlockingQueue<ServiceViewSnapshot> received = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        assertThat(client.register(Collections.singletonList(registration("10.0.0.1", 8080)))
                .get(0).getAccepted()).isTrue();
        ServiceViewSnapshot oldOnline = awaitSnapshot(received, 1);
        client.close();

        // 停止旧服务端并以全新空状态启动新服务端：新连接的基线版本将从 0 开始。
        server.stop();
        startServer("node-disk-e2e", 2L);

        client = newClient(cacheDir, true);
        ServiceViewSnapshot stale = client.getServiceView(ORDERS);
        assertThat(stale).isNotNull();
        assertThat(stale.isStale()).isTrue();
        assertThat(stale.version().compareTo(oldOnline.version())).isEqualTo(0);

        BlockingQueue<ServiceViewSnapshot> newReceived = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client.subscribe(ORDERS, snapshot -> newReceived.offer(snapshot));
        client.start();
        ServiceViewSnapshot online = awaitSnapshot(newReceived, 0);

        assertThat(online.isStale()).isFalse();
        assertThat(online.source()).isEqualTo(ServiceViewSnapshot.Source.SERVER);
        assertThat(online.version().compareTo(stale.version())).isLessThanOrEqualTo(0);
        // 在线首帧必须无条件替换 stale 兜底视图，缓存不再保留陈旧标记。
        ServiceViewSnapshot cached = client.getServiceView(ORDERS);
        assertThat(cached).isNotNull();
        assertThat(cached.isStale()).isFalse();
        assertThat(cached).isSameAs(online);
    }

    /** 启动指定名称与 epoch 的全新 in-process 空状态服务端。 */
    private void startServer(String nodeId, long epoch) {
        RegistryConfig config = RegistryConfig.builder()
                .heartbeatIntervalMs(200L)
                .sessionTtlMs(2_000L)
                .disconnectGraceMs(200L)
                .graceSweepIntervalMs(100L)
                .ttlScanIntervalMs(500L)
                .pushCoalesceWindowMs(20L)
                .pushFlushIntervalMs(10L)
                .build();
        ServerOptions options = ServerOptions.builder()
                .nodeId(nodeId)
                .epoch(epoch)
                .host("127.0.0.1")
                .port(0)
                .config(config)
                .build();
        server = new DiscoveryNodeServer(options);
        serverName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(server, InProcessServerBuilder.forName(serverName));
    }

    /** 构造指向当前 in-process 服务端的客户端。 */
    private WeaverClient newClient(Path cacheDir, boolean allowStaleOnStartup) {
        SdkOptions.Builder builder = SdkOptions.builder()
                .addEndpoint("in-process://weaver-disk-test")
                .clientId("sdk-disk-e2e-client")
                .rpcTimeoutMs(3_000L)
                .reconnectInitialDelayMs(20L)
                .reconnectMaxDelayMs(100L)
                .retryInitialDelayMs(20L)
                .retryMaxDelayMs(100L)
                .localSnapshotDir(cacheDir.toString())
                .allowStaleOnStartup(allowStaleOnStartup);
        final String targetName = serverName;
        ChannelFactory factory = new ChannelFactory() {
            @Override
            public ManagedChannel create(String endpoint) {
                return InProcessChannelBuilder.forName(targetName).build();
            }
        };
        return new WeaverClient(builder.build(), factory);
    }

    /** 构造协议注册信息（protocol=http，zone/region 固定，版本 1.0.0）。 */
    private static InstanceRegistration registration(String host, int port) {
        return InstanceRegistration.newBuilder()
                .setServiceKey(ORDERS)
                .setHost(host)
                .setPort(port)
                .setCluster("default")
                .setProtocol("http")
                .setZone("zone-a")
                .setRegion("region-a")
                .setVersion("1.0.0")
                .build();
    }

    /** 等待回调队列中出现指定实例数量的快照；中间旧版本快照全部丢弃，超时失败。 */
    private static ServiceViewSnapshot awaitSnapshot(BlockingQueue<ServiceViewSnapshot> queue, int instanceCount)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        ServiceViewSnapshot last = null;
        while (System.nanoTime() < deadlineNanos) {
            ServiceViewSnapshot snapshot = queue.poll(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (snapshot == null) {
                break;
            }
            last = snapshot;
            if (snapshot.instances().size() == instanceCount) {
                return snapshot;
            }
        }
        throw new AssertionError("timed out waiting for snapshot with " + instanceCount
                + " instances; last=" + last);
    }
}
