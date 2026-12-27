package com.meepio.middleware.weaver.sdk;

import com.google.protobuf.ByteString;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.DeltaFrame;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.ErrorCode;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.HelloAck;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.PushMode;
import com.meepio.middleware.weaver.proto.PushType;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.proto.SnapshotFrame;
import com.meepio.middleware.weaver.proto.SubscribeRequest;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionHandle;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 订阅链路健壮性测试：使用可控的替身 Discovery 服务端验证 SDK 在
 * {@code need_snapshot} 单飞、损坏分片回退、DELTA 回退以及旧/重复版本丢弃场景下的行为。
 *
 * <p>替身服务端只实现 {@code openSession} / {@code subscribe} / {@code fetchServiceSnapshot}
 * 三个方法，供测试精确控制推送帧发散的时机与内容。</p>
 */
class ServiceSubscriptionResilienceTest {
    /** 单次异步等待上限（秒）。 */
    private static final long AWAIT_SECONDS = 5L;
    /** 测试服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder()
            .setNamespace("default").setServiceName("orders").setCluster("default").build();

    /** 替身 Discovery 服务。 */
    private FakeDiscoveryService fake;
    /** in-process 服务端名称。 */
    private String serverName;
    /** in-process 服务端。 */
    private Server server;
    /** 被测客户端。 */
    private WeaverClient client;
    /** 订阅监听器收到的快照队列。 */
    private BlockingQueue<ServiceViewSnapshot> received;

    /** 启动替身服务与客户端。 */
    @BeforeEach
    void setUp() throws Exception {
        fake = new FakeDiscoveryService();
        serverName = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(serverName).addService(fake).build().start();
        SdkOptions options = SdkOptions.builder()
                .addEndpoint("in-process://fake")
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
        client = new WeaverClient(options, factory);
        received = new LinkedBlockingQueue<ServiceViewSnapshot>();
    }

    /** 释放客户端与服务端资源。 */
    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    /**
     * need_snapshot 触发异步完整快照拉取，且并发重复标记在单飞期间只发起一次拉取；
     * 拉取完成后正确处理下一次 need_snapshot。
     */
    @Test
    void needSnapshotTriggersSingleFlightFetch() throws Exception {
        SubscriptionHandle handle = client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        StreamObserver<ServicePush> pushStream = awaitSubscribeStream();

        // 连续两次 need_snapshot：应合并为一次在途拉取。
        pushStream.onNext(needSnapshotFrame());
        pushStream.onNext(needSnapshotFrame());
        StreamObserver<ServiceSnapshotChunk> firstFetch = awaitFetchStream();
        awaitFetchCount(1);

        // 拉取在途期间再收到 need_snapshot：仍不得开启第二次拉取。
        pushStream.onNext(needSnapshotFrame());
        Thread.sleep(150L);
        assertThat(fake.fetchCount.get()).isEqualTo(1);

        // 完成第一次拉取：客户端应校验并应用版本 (5,0) 的快照。
        emitSnapshot(firstFetch, viewWithInstance("10.0.0.5"), 5L, 0L, "digest-5");
        ServiceViewSnapshot applied = awaitSnapshot(5L);
        assertThat(applied.instances()).hasSize(1);
        assertThat(applied.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.5");
        assertThat(client.getServiceView(ORDERS)).isSameAs(applied);

        // 完成后单飞状态释放：新的 need_snapshot 应发起第二次拉取。
        pushStream.onNext(needSnapshotFrame());
        StreamObserver<ServiceSnapshotChunk> secondFetch = awaitFetchStream();
        awaitFetchCount(2);
        emitSnapshot(secondFetch, viewWithInstance("10.0.0.6"), 6L, 0L, "digest-6");
        ServiceViewSnapshot appliedSecond = awaitSnapshot(6L);
        assertThat(appliedSecond.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.6");

        handle.unsubscribe();
    }

    /**
     * 推送流中的完整快照分片校验和错误：不应用损坏数据，自动触发主动拉取完整快照兜底。
     */
    @Test
    void corruptedPushSnapshotFallsBackToFullFetch() throws Exception {
        client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        StreamObserver<ServicePush> pushStream = awaitSubscribeStream();

        byte[] payload = StableSerializer.serialize(viewWithInstance("10.0.0.7"));
        ServicePush corrupted = ServicePush.newBuilder()
                .setServiceKey(ORDERS)
                .setPushType(PushType.SNAPSHOT)
                .setApRev(3L)
                .setCpRev(0L)
                .setSnapshot(SnapshotFrame.newBuilder()
                        .setSnapshotId("bad-snapshot")
                        .setChunkIndex(0)
                        .setChunkCount(1)
                        // 故意使用错误校验和，模拟传输/服务端装配损坏。
                        .setChecksum(StableSerializer.sha256Hex(new byte[]{1, 2, 3}))
                        .setPayload(ByteString.copyFrom(payload)))
                .build();
        pushStream.onNext(corrupted);

        StreamObserver<ServiceSnapshotChunk> fetch = awaitFetchStream();
        awaitFetchCount(1);
        // 损坏帧不得被应用为基线。
        assertThat(client.getServiceView(ORDERS)).isNull();

        emitSnapshot(fetch, viewWithInstance("10.0.0.8"), 4L, 0L, "digest-4");
        ServiceViewSnapshot applied = awaitSnapshot(4L);
        assertThat(applied.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.8");
    }

    /**
     * 推送流版本过滤：重复/旧版本帧被整帧丢弃；DELTA 帧 M1 不解释并回退完整快照拉取。
     */
    @Test
    void dropsStaleAndDuplicatePushesAndFallsBackOnDelta() throws Exception {
        client.subscribe(ORDERS, snapshot -> received.offer(snapshot));
        client.start();
        StreamObserver<ServicePush> pushStream = awaitSubscribeStream();

        // 基线：版本 (5,0)。
        emitPushSnapshot(pushStream, viewWithInstance("10.0.0.1"), 5L, 0L, "s-5");
        ServiceViewSnapshot baseline = awaitSnapshot(5L);
        assertThat(baseline.instances()).hasSize(1);

        // 重复版本与更旧版本：整帧丢弃，不覆盖基线也不触发回调。
        emitPushSnapshot(pushStream, viewWithInstance("10.0.0.99"), 5L, 0L, "dup-5");
        emitPushSnapshot(pushStream, viewWithInstance("10.0.0.98"), 4L, 0L, "old-4");
        assertThat(received.poll(300L, TimeUnit.MILLISECONDS)).isNull();
        assertThat(client.getServiceView(ORDERS)).isSameAs(baseline);

        // DELTA 帧：M1 不应用增量，改为异步拉取完整快照。
        ServicePush delta = ServicePush.newBuilder()
                .setServiceKey(ORDERS)
                .setPushType(PushType.DELTA)
                .setApRev(6L)
                .setCpRev(0L)
                .setDelta(DeltaFrame.newBuilder().setDeltaId("delta-6").build())
                .build();
        pushStream.onNext(delta);

        StreamObserver<ServiceSnapshotChunk> fetch = awaitFetchStream();
        awaitFetchCount(1);
        emitSnapshot(fetch, viewWithInstance("10.0.0.2"), 6L, 0L, "digest-6");
        ServiceViewSnapshot applied = awaitSnapshot(6L);
        assertThat(applied.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.2");
    }

    /** 构造 need_snapshot 轻量通知帧。 */
    private static ServicePush needSnapshotFrame() {
        return ServicePush.newBuilder()
                .setServiceKey(ORDERS)
                .setPushType(PushType.SNAPSHOT)
                .setNeedSnapshot(true)
                .build();
    }

    /** 构造包含单个实例的完整服务视图。 */
    private static ServiceView viewWithInstance(String host) {
        return ServiceView.newBuilder()
                .setServiceKey(ORDERS)
                .addInstances(InstanceView.newBuilder()
                        .setKey(com.meepio.middleware.weaver.proto.InstanceKey.newBuilder()
                                .setServiceKey(ORDERS).setHost(host).setPort(8080).build())
                        .setProtocol("http")
                        .setVersion("1.0.0"))
                .build();
    }

    /** 通过推送流下发完整快照帧（单分片，校验和正确）。 */
    private static void emitPushSnapshot(StreamObserver<ServicePush> observer, ServiceView view,
                                         long apRev, long cpRev, String snapshotId) {
        byte[] payload = StableSerializer.serialize(view);
        ServicePush push = ServicePush.newBuilder()
                .setServiceKey(ORDERS)
                .setPushType(PushType.SNAPSHOT)
                .setApRev(apRev)
                .setCpRev(cpRev)
                .setSnapshot(SnapshotFrame.newBuilder()
                        .setSnapshotId(snapshotId)
                        .setChunkIndex(0)
                        .setChunkCount(1)
                        .setChecksum(StableSerializer.sha256Hex(payload))
                        .setPayload(ByteString.copyFrom(payload)))
                .build();
        observer.onNext(push);
    }

    /** 响应一次完整快照拉取：单分片下发并结束流。 */
    private static void emitSnapshot(StreamObserver<ServiceSnapshotChunk> observer, ServiceView view,
                                     long apRev, long cpRev, String viewDigest) {
        byte[] payload = StableSerializer.serialize(view);
        ServiceSnapshotChunk chunk = ServiceSnapshotChunk.newBuilder()
                .setServiceKey(ORDERS)
                .setSnapshotId("snap-" + apRev + "-" + cpRev)
                .setChunkIndex(0)
                .setChunkCount(1)
                .setChecksum(StableSerializer.sha256Hex(payload))
                .setPayload(ByteString.copyFrom(payload))
                .setApRev(apRev)
                .setCpRev(cpRev)
                .setViewDigest(viewDigest)
                .build();
        observer.onNext(chunk);
        observer.onCompleted();
    }

    /** 等待 SDK 建立订阅流。 */
    private StreamObserver<ServicePush> awaitSubscribeStream() throws InterruptedException {
        StreamObserver<ServicePush> stream = fake.subscribeStreams.poll(AWAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(stream).as("timed out waiting for subscribe stream").isNotNull();
        return stream;
    }

    /** 等待 SDK 发起一次主动完整快照拉取。 */
    private StreamObserver<ServiceSnapshotChunk> awaitFetchStream() throws InterruptedException {
        StreamObserver<ServiceSnapshotChunk> stream = fake.fetchStreams.poll(AWAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(stream).as("timed out waiting for fetch snapshot stream").isNotNull();
        return stream;
    }

    /** 轮询等待拉取次数达到期望值（客户端异步发起，允许短暂调度延迟）。 */
    private void awaitFetchCount(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (fake.fetchCount.get() < expected && System.nanoTime() < deadline) {
            Thread.sleep(10L);
        }
        assertThat(fake.fetchCount.get()).isGreaterThanOrEqualTo(expected);
    }

    /** 等待监听器收到指定 apRev 的快照。 */
    private ServiceViewSnapshot awaitSnapshot(long apRev) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            ServiceViewSnapshot snapshot = received.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (snapshot == null) {
                break;
            }
            if (snapshot.apRev() == apRev) {
                return snapshot;
            }
        }
        throw new AssertionError("timed out waiting for snapshot apRev=" + apRev);
    }

    /**
     * 可控替身 Discovery 服务：自动完成 Hello 握手，保存订阅流与快照拉取流供测试注入响应。
     */
    private static final class FakeDiscoveryService extends DiscoveryServiceGrpc.DiscoveryServiceImplBase {
        /** 主动快照拉取调用次数。 */
        final AtomicInteger fetchCount = new AtomicInteger();
        /** 每次 subscribe 调用产生的服务端推送观察者。 */
        final BlockingQueue<StreamObserver<ServicePush>> subscribeStreams =
                new LinkedBlockingQueue<StreamObserver<ServicePush>>();
        /** 每次 fetchServiceSnapshot 调用产生的服务端分片观察者。 */
        final BlockingQueue<StreamObserver<ServiceSnapshotChunk>> fetchStreams =
                new LinkedBlockingQueue<StreamObserver<ServiceSnapshotChunk>>();

        @Override
        public StreamObserver<ClientFrame> openSession(final StreamObserver<ServerFrame> responseObserver) {
            return new StreamObserver<ClientFrame>() {
                @Override
                public void onNext(ClientFrame frame) {
                    if (frame.hasHello()) {
                        // 长心跳周期：测试期间避免心跳帧干扰；握手字段与真实服务端协议一致。
                        HelloAck ack = HelloAck.newBuilder()
                                .setSessionId("fake-session")
                                .setResumeToken("fake-token")
                                .setHeartbeatIntervalMs(60_000)
                                .setTtlMs(180_000)
                                .setGraceMs(3_000)
                                .setPushMode(PushMode.SNAPSHOT_ONLY)
                                .setMaxRegisterBatch(1_000)
                                .setCode(ErrorCode.OK)
                                .build();
                        responseObserver.onNext(ServerFrame.newBuilder().setHelloAck(ack).build());
                    }
                }

                @Override
                public void onError(Throwable failure) {
                    // 客户端断开：无需处理。
                }

                @Override
                public void onCompleted() {
                    responseObserver.onCompleted();
                }
            };
        }

        @Override
        public void subscribe(SubscribeRequest request, StreamObserver<ServicePush> responseObserver) {
            // 不主动下发基线：由各测试用例精确控制首帧与后续帧。
            subscribeStreams.offer(responseObserver);
        }

        @Override
        public void fetchServiceSnapshot(FetchServiceSnapshotRequest request,
                                         StreamObserver<ServiceSnapshotChunk> responseObserver) {
            fetchCount.incrementAndGet();
            fetchStreams.offer(responseObserver);
        }
    }
}
