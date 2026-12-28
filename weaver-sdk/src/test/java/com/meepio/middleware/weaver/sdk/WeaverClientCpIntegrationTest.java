package com.meepio.middleware.weaver.sdk;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.proto.Durability;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.cp.CpWriteAck;
import com.meepio.middleware.weaver.sdk.cp.PersistentInstanceRegistration;
import com.meepio.middleware.weaver.sdk.subscription.ServiceViewListener;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionHandle;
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

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Weaver SDK CP 持久实例端到端集成测试：通过 in-process gRPC 连接真实启用 CP 的
 * {@code DiscoveryNodeServer}，验证 CP 写入、合并视图推送、会话关闭后持久保留、显式删除与错误处理。
 */
class WeaverClientCpIntegrationTest {
    /** 异步等待上限（秒）。 */
    private static final long AWAIT_SECONDS = 10L;
    /** 测试服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder().setGroup("default")
            .setNamespace("default").setServiceName("orders").build();

    /** 临时目录：承载 CP Raft 数据。 */
    @TempDir
    Path tempDir;
    /** 真实 Discovery Node 测试服务器（启用 CP）。 */
    private DiscoveryNodeServer server;
    /** in-process 服务端名称。 */
    private String serverName;
    /** 被测 SDK 客户端。 */
    private WeaverClient client;

    /** 启动启用单节点 CP 的 in-process 服务端并等待选主完成。 */
    @BeforeEach
    void setUp() throws Exception {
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
                .nodeId("node-sdk-cp-e2e")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(config)
                .cpEnabled(true)
                .cpDataDir(tempDir.resolve("cp-raft").toString())
                .cpGroupId("weaver-sdk-cp-" + UUID.randomUUID())
                .cpPeerId("127.0.0.1:" + freePort())
                .build();
        server = new DiscoveryNodeServer(options);
        serverName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(server, InProcessServerBuilder.forName(serverName));
        awaitLeader(server, 15_000L);
    }

    /** 关闭客户端与服务端，释放所有线程与 in-process 资源。 */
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
     * CP 写入 -> 订阅推送合并视图 -> 会话关闭后持久实例不消失 -> 新客户端可读取 -> 显式删除后消失。
     */
    @Test
    void persistsAcrossSessionCloseAndDeletesExplicitly() throws Exception {
        final BlockingQueue<ServiceViewSnapshot> received = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client = newClient();
        ServiceViewListener listener = new ServiceViewListener() {
            @Override
            public void onServiceView(ServiceViewSnapshot snapshot) {
                received.offer(snapshot);
            }
        };
        SubscriptionHandle handle = client.subscribe(ORDERS, listener);
        client.start();
        assertThat(client.isReady()).isTrue();
        ServiceViewSnapshot baseline = awaitSnapshot(received, 0);
        assertThat(baseline.instances()).isEmpty();

        PersistentInstanceRegistration registration = PersistentInstanceRegistration.builder()
                .serviceKey(ORDERS)
                .host("10.0.0.7")
                .port(8080)
                .instanceId("orders-inst-1").cluster("default")
                .enabled(true)
                .weight(100)
                .protocol("native")
                .zone("zone-a")
                .region("region-a")
                .version("1.0.0")
                .metadata(java.util.Collections.singletonMap("idc", "bj"))
                .build();

        // 幂等键相同的重复写入返回相同的服务端结果（不重复推进/重建）。
        CpWriteAck ack = client.putPersistentInstance(registration, "idem-put-1");
        assertThat(ack.cpRev()).isPositive();
        assertThat(ack.resourceVersion()).isNotBlank();
        CpWriteAck replay = client.putPersistentInstance(registration, "idem-put-1");
        assertThat(replay.cpRev()).isEqualTo(ack.cpRev());
        assertThat(replay.resourceVersion()).isEqualTo(ack.resourceVersion());

        // CP 投影变化触发订阅推送；合并视图应包含 CP 持久实例及其协议/权重/metadata/zone 等字段。
        ServiceViewSnapshot afterPut = awaitSnapshot(received, 1);
        InstanceView view = afterPut.instances().get(0);
        assertThat(view.getKey().getHost()).isEqualTo("10.0.0.7");
        assertThat(view.getKey().getPort()).isEqualTo(8080);
        assertThat(view.getInstanceId()).isEqualTo("orders-inst-1");
        assertThat(view.getDurability()).isEqualTo(Durability.PERSISTENT);
        assertThat(view.getEnabled()).isTrue();
        assertThat(view.getProtocol()).isEqualTo("native");
        assertThat(view.getWeight()).isEqualTo(100);
        assertThat(view.getZone()).isEqualTo("zone-a");
        assertThat(view.getRegion()).isEqualTo("region-a");
        assertThat(view.getVersion()).isEqualTo("1.0.0");
        assertThat(view.getMetadataMap()).containsEntry("idc", "bj");

        // 关闭会话（AP 临时实例会被立即删除），CP 持久实例应继续存在。
        handle.unsubscribe();
        client.close();
        assertThat(client.isClosed()).isTrue();

        client = newClient();
        client.start();
        ServiceViewSnapshot afterReconnect = client.fetchServiceSnapshot(ORDERS);
        assertThat(afterReconnect.instances()).hasSize(1);
        assertThat(afterReconnect.instances().get(0).getInstanceId()).isEqualTo("orders-inst-1");

        // 显式删除 CP 持久实例后快照为空。
        CpWriteAck deleteAck = client.deletePersistentInstance(ORDERS, "10.0.0.7", 8080, "idem-del-1");
        assertThat(deleteAck.cpRev()).isPositive();
        ServiceViewSnapshot afterDelete = client.fetchServiceSnapshot(ORDERS);
        assertThat(afterDelete.instances()).isEmpty();

        // 关闭后调用 CP 写入接口按本地已关闭 fail-fast。
        client.close();
        assertThatThrownBy(() -> client.putPersistentInstance(registration))
                .isInstanceOf(IllegalStateException.class);
    }

    /** 服务端未启用 CP 时，CP 写入应返回明确的 UNSUPPORTED 错误，而不是静默成功。 */
    @Test
    void rejectsCpWriteWhenServerCpDisabled() {
        // 另起一个未启用 CP 的 in-process 服务端，验证错误码映射。
        DiscoveryNodeServer apOnly = new DiscoveryNodeServer(ServerOptions.builder()
                .nodeId("node-sdk-ap-only")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.builder().pushCoalesceWindowMs(10L).build())
                .build());
        String apName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(apOnly, InProcessServerBuilder.forName(apName));
        WeaverClient apClient = new WeaverClient(SdkOptions.builder()
                .addEndpoint("in-process://weaver-ap-only")
                .clientId("sdk-cp-disabled-client")
                .rpcTimeoutMs(3_000L)
                .build(), new ChannelFactory() {
                    @Override
                    public ManagedChannel create(String endpoint) {
                        return InProcessChannelBuilder.forName(apName).build();
                    }
                });
        try {
            apClient.start();
            PersistentInstanceRegistration registration = PersistentInstanceRegistration.builder()
                    .serviceKey(ORDERS)
                    .host("10.0.0.8")
                    .port(8081)
                    .instanceId("orders-inst-2").cluster("default")
                    .build();
            assertThatThrownBy(() -> apClient.putPersistentInstance(registration))
                    .isInstanceOf(RegistryException.class)
                    .satisfies(error -> assertThat(((RegistryException) error).code())
                            .isEqualTo(ErrorCode.UNSUPPORTED));
        } finally {
            apClient.close();
            apOnly.stop();
        }
    }

    /** 等待单节点 CP 选主成功，超时直接失败。 */
    private static void awaitLeader(DiscoveryNodeServer server, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (server.cpRuntime() != null && server.cpRuntime().raftNode().isLeader()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("CP raft node did not become leader within " + timeoutMs + " ms");
    }

    /** 构造指向当前 in-process 服务端的客户端。 */
    private WeaverClient newClient() {
        SdkOptions options = SdkOptions.builder()
                .addEndpoint("in-process://weaver-cp-test")
                .clientId("sdk-cp-e2e-client")
                .rpcTimeoutMs(3_000L)
                .reconnectInitialDelayMs(20L)
                .reconnectMaxDelayMs(100L)
                .retryInitialDelayMs(20L)
                .retryMaxDelayMs(100L)
                .build();
        return new WeaverClient(options, new ChannelFactory() {
            @Override
            public ManagedChannel create(String endpoint) {
                return InProcessChannelBuilder.forName(serverName).build();
            }
        });
    }

    /** 等待回调队列中出现指定实例数的快照，超时失败。 */
    private static ServiceViewSnapshot awaitSnapshot(BlockingQueue<ServiceViewSnapshot> queue, int instanceCount)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        ServiceViewSnapshot last = null;
        while (System.nanoTime() < deadline) {
            ServiceViewSnapshot snapshot = queue.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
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

    /** 申请一个本机空闲端口供单节点 CP Raft 使用。 */
    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
