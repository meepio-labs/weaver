package com.meepio.middleware.weaver.sdk;

import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.proto.ErrorCode;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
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

import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WeaverClient} 端到端集成测试：SDK 通过 in-process gRPC 通道连接真实
 * {@code DiscoveryNodeServer}（真实 AP 引擎、推送分发与 gRPC 服务实现），验证
 * 会话建立、订阅首帧基线、注册/注销触发推送、同步快照拉取与显式关闭清理全链路。
 *
 * <p>时间参数使用真实系统时钟配合较小合并窗口，所有等待均带超时保护。</p>
 */
class WeaverClientIntegrationTest {
    /** 单次异步等待上限（秒）。 */
    private static final long AWAIT_SECONDS = 5L;
    /** 测试服务键：default/default/orders/default（含显式默认 group，服务端响应会回传规范 group）。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder()
            .setNamespace("default").setGroup("default").setServiceName("orders").build();

    /** 真实 Discovery Node 测试服务器。 */
    private DiscoveryNodeServer server;
    /** in-process 服务端名称。 */
    private String serverName;
    /** 被测 SDK 客户端。 */
    private WeaverClient client;

    /** 每个用例启动独立的 in-process 服务端，使用较短合并窗口加快推送触发。 */
    @BeforeEach
    void setUp() {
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
                .nodeId("node-sdk-e2e")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(config)
                .build();
        server = new DiscoveryNodeServer(options);
        serverName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(server, InProcessServerBuilder.forName(serverName));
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
     * 全链路：先订阅后启动 -> 注册触发推送 -> 拉取快照一致 -> 注销触发推送 -> 关闭立即删除实例。
     */
    @Test
    void subscribesRegistersPushesDeregistersAndCloses() throws Exception {
        final BlockingQueue<ServiceViewSnapshot> received = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client = newClient();
        ServiceViewListener listener = new ServiceViewListener() {
            @Override
            public void onServiceView(ServiceViewSnapshot snapshot) {
                received.offer(snapshot);
            }
        };
        // 允许在 start 之前订阅：等待会话建立后的服务端首帧基线。
        SubscriptionHandle handle = client.subscribe(ORDERS, listener);
        assertThat(handle.isActive()).isTrue();

        client.start();
        assertThat(client.isReady()).isTrue();
        assertThat(client.sessionId()).isNotBlank();
        // 服务端订阅立即下发首帧基线（空视图）。
        ServiceViewSnapshot baseline = awaitSnapshot(received, 0);
        assertThat(baseline.serviceKey()).isEqualTo(ORDERS);

        // 注册第一个实例 -> 推送快照应包含该实例且 apRev 推进。
        InstanceRegistration first = registration("10.0.0.1", 8080);
        List<InstanceAck> registerAcks = client.register(Collections.singletonList(first));
        assertThat(registerAcks).hasSize(1);
        assertThat(registerAcks.get(0).getAccepted()).isTrue();
        assertThat(registerAcks.get(0).getCode()).isEqualTo(ErrorCode.OK);

        ServiceViewSnapshot afterRegister = awaitSnapshot(received, 1);
        assertThat(afterRegister.instances()).hasSize(1);
        assertThat(afterRegister.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
        assertThat(afterRegister.apRev()).isGreaterThanOrEqualTo(1L);
        assertThat(client.getServiceView(ORDERS)).isSameAs(afterRegister);

        // 同步拉取完整快照：应与推送基线一致且包含同一实例。
        ServiceViewSnapshot fetched = client.fetchServiceSnapshot(ORDERS);
        assertThat(fetched.instances()).hasSize(1);
        assertThat(fetched.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
        assertThat(fetched.version().compareTo(afterRegister.version())).isGreaterThanOrEqualTo(0);

        // 注册第二个实例 -> 推送包含两个实例。
        InstanceRegistration second = registration("10.0.0.2", 8080);
        List<InstanceAck> secondAck = client.register(Collections.singletonList(second));
        assertThat(secondAck.get(0).getAccepted()).isTrue();
        ServiceViewSnapshot twoInstances = awaitSnapshot(received, 2);
        assertThat(twoInstances.instances()).hasSize(2);

        // 注销第二个实例 -> 推送回落到一个实例。
        List<InstanceAck> deregisterAcks = client.deregister(Collections.singletonList(
                key("10.0.0.2", 8080)));
        assertThat(deregisterAcks).hasSize(1);
        assertThat(deregisterAcks.get(0).getAccepted()).isTrue();
        ServiceViewSnapshot oneInstance = awaitSnapshot(received, 1);
        assertThat(oneInstance.instances()).hasSize(1);
        assertThat(oneInstance.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");

        // 取消订阅后不再回调；句柄幂等。
        handle.unsubscribe();
        assertThat(handle.isActive()).isFalse();
        handle.unsubscribe();

        // 显式关闭：发送 Close 帧，服务端按 CLIENT_CLOSE 立即删除剩余实例。
        client.close();
        assertThat(client.isClosed()).isTrue();
        assertThat(client.isReady()).isFalse();
        assertThat(client.getServiceView(ORDERS)).isNull();
        InstanceRecord record = server.engine().record(com.meepio.middleware.weaver.ap.model.instance.InstanceKey.of(
                com.meepio.middleware.weaver.ap.model.instance.ServiceKey.of("default", "default", "orders"),
                "10.0.0.1", 8080));
        assertThat(record).isNotNull();
        assertThat(record.deleted()).isTrue();
    }

    /** 同一服务名不同 group 的 Provider 完全隔离：各自快照只包含本组实例。 */
    @Test
    void isolatesProviderGroups() {
        client = newClient();
        client.start();
        ServiceKey gray = ORDERS.toBuilder().setGroup("gray").build();
        ServiceKey canary = ORDERS.toBuilder().setGroup("canary").build();
        InstanceRegistration grayReg = registration("10.0.0.11", 8081).toBuilder()
                .setServiceKey(gray).build();
        InstanceRegistration canaryReg = registration("10.0.0.12", 8082).toBuilder()
                .setServiceKey(canary).build();
        List<InstanceAck> acks = client.register(java.util.Arrays.asList(grayReg, canaryReg));
        assertThat(acks).hasSize(2);
        assertThat(acks.get(0).getAccepted()).isTrue();
        assertThat(acks.get(1).getAccepted()).isTrue();

        ServiceViewSnapshot grayView = client.fetchServiceSnapshot(gray);
        assertThat(grayView.instances()).hasSize(1);
        assertThat(grayView.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.11");
        assertThat(grayView.serviceKey().getGroup()).isEqualTo("gray");

        ServiceViewSnapshot canaryView = client.fetchServiceSnapshot(canary);
        assertThat(canaryView.instances()).hasSize(1);
        assertThat(canaryView.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.12");

        // 默认分组看不到 gray/canary 的实例，证明 group 是硬隔离维度。
        ServiceViewSnapshot defaultView = client.fetchServiceSnapshot(ORDERS);
        assertThat(defaultView.instances()).isEmpty();
    }

    /** 未订阅时也可直接同步拉取快照；重复关闭幂等；关闭后业务操作抛 IllegalStateException。 */
    @Test
    void fetchesSnapshotWithoutSubscriptionAndRejectsOperationsAfterClose() {
        client = newClient();
        client.start();
        List<InstanceAck> acks = client.register(Collections.singletonList(registration("10.0.0.9", 9090)));
        assertThat(acks.get(0).getAccepted()).isTrue();

        ServiceViewSnapshot snapshot = client.fetchServiceSnapshot(ORDERS);

        assertThat(snapshot.instances()).hasSize(1);
        assertThat(snapshot.instances().get(0).getKey().getPort()).isEqualTo(9090);
        assertThat(client.getServiceView(ORDERS)).isSameAs(snapshot);

        client.close();
        client.close();
        assertThat(client.isClosed()).isTrue();
        assertThatThrownBy(() -> client.register(Collections.singletonList(registration("10.0.0.10", 9090))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> client.subscribe(ORDERS, snapshot1 -> { }))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> client.fetchServiceSnapshot(ORDERS))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(client::start).isInstanceOf(IllegalStateException.class);
    }

    /** 局部参数校验：非法服务键、重复监听器在本地快速失败。 */
    @Test
    void validatesSubscribeArgumentsLocally() {
        client = newClient();
        ServiceKey invalid = ServiceKey.newBuilder().setGroup("default").setNamespace("default").build();
        assertThatThrownBy(() -> client.subscribe(invalid, snapshot -> { }))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.subscribe(ORDERS, null))
                .isInstanceOf(IllegalArgumentException.class);

        ServiceViewListener listener = snapshot -> { };
        SubscriptionHandle handle = client.subscribe(ORDERS, listener);
        assertThatThrownBy(() -> client.subscribe(ORDERS, listener))
                .isInstanceOf(IllegalArgumentException.class);
        handle.unsubscribe();
        // 取消后可重新订阅同一监听器实例。
        SubscriptionHandle again = client.subscribe(ORDERS, listener);
        assertThat(again.isActive()).isTrue();
        again.unsubscribe();
    }

    /**
     * 断线重连：服务端重启后客户端自动重连（resume 失败转新会话）、清空旧连接缓存、
     * 重建订阅流，并通过重连后的立即心跳发现缺失实例完成自动补注册。
     */
    @Test
    void reconnectsResubscribesAndReRegistersAfterServerRestart() throws Exception {
        final BlockingQueue<ServiceViewSnapshot> received = new LinkedBlockingQueue<ServiceViewSnapshot>();
        client = newClient();
        client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        String firstSessionId = client.sessionId();
        assertThat(firstSessionId).isNotBlank();

        // 在第一个服务端上注册实例并确认推送到达。
        assertThat(client.register(Collections.singletonList(registration("10.0.0.1", 8080)))
                .get(0).getAccepted()).isTrue();
        assertThat(awaitSnapshot(received, 1).instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");

        // 停止第一个服务端（模拟节点宕机/发布），再以相同 in-process 名称启动全新空状态服务端。
        server.stop();
        ServerOptions restartedOptions = ServerOptions.builder()
                .nodeId("node-sdk-e2e")
                .epoch(2L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.builder()
                        .heartbeatIntervalMs(200L)
                        .sessionTtlMs(2_000L)
                        .disconnectGraceMs(200L)
                        .graceSweepIntervalMs(100L)
                        .ttlScanIntervalMs(500L)
                        .pushCoalesceWindowMs(20L)
                        .pushFlushIntervalMs(10L)
                        .build())
                .build();
        server = new DiscoveryNodeServer(restartedOptions);
        serverName = InProcessServerBuilder.generateName();
        DiscoveryNodeServerTestSupport.startOn(server, InProcessServerBuilder.forName(serverName));

        // channelFactory 闭包读取最新 serverName，因此新连接会指向重启后的服务端。
        // 等待重连成功、订阅重建以及自动补注册后的推送快照。
        // 旧连接可能尚未感知服务端停止，因此不能只等 isReady，必须等新的 sessionId 出现。
        assertThat(awaitNewSession(client, firstSessionId)).isTrue();
        assertThat(client.isReady()).isTrue();
        ServiceViewSnapshot afterReconnect = awaitSnapshot(received, 1);
        assertThat(afterReconnect.instances()).hasSize(1);
        assertThat(afterReconnect.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
        assertThat(client.getServiceView(ORDERS)).isSameAs(afterReconnect);
    }

    /** 轮询等待客户端重连后拿到全新的 sessionId（旧会话 id 不变说明尚未完成重连）。 */
    private static boolean awaitNewSession(WeaverClient client, String previousSessionId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            String current = client.sessionId();
            if (client.isReady() && current != null && !current.equals(previousSessionId)) {
                return true;
            }
            Thread.sleep(20L);
        }
        return false;
    }

    /** 构造指向 in-process 服务端的客户端，注入每次新建通道的工厂。 */
    private WeaverClient newClient() {
        SdkOptions options = SdkOptions.builder()
                .addEndpoint("in-process://weaver-test")
                .clientId("sdk-e2e-client")
                .rpcTimeoutMs(3_000L)
                .reconnectInitialDelayMs(20L)
                .reconnectMaxDelayMs(100L)
                .retryInitialDelayMs(20L)
                .retryMaxDelayMs(100L)
                .build();
        ChannelFactory factory = new ChannelFactory() {
            @Override
            public ManagedChannel create(String endpoint) {
                return InProcessChannelBuilder.forName(serverName).build();
            }
        };
        return new WeaverClient(options, factory);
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

    /** 构造协议实例键。 */
    private static InstanceKey key(String host, int port) {
        return InstanceKey.newBuilder().setServiceKey(ORDERS).setHost(host).setPort(port).build();
    }

    /**
     * 等待回调队列中出现指定实例数量的快照；中间旧版本快照全部丢弃，超时失败。
     *
     * @param queue         监听器回调接收队列
     * @param instanceCount 期望实例数
     * @return 满足实例数的快照
     */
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
