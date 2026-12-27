package com.meepio.middleware.weaver.server.grpc.transport;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.epoch.EpochRegistry;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.MembershipTransport;
import com.meepio.middleware.weaver.ap.membership.swim.PingResult;
import com.meepio.middleware.weaver.ap.membership.swim.SwimRuntime;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.proto.ClusterServiceGrpc;
import com.meepio.middleware.weaver.proto.FetchInternalSnapshotRequest;
import com.meepio.middleware.weaver.proto.InternalSnapshotChunk;
import com.meepio.middleware.weaver.proto.SyncFrame;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.service.ClusterServiceImpl;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GrpcSyncTransport} 集成测试：通过 in-process gRPC 与真实 {@link ClusterServiceImpl}
 * 交互，覆盖区间拉取、内部快照分片重组与校验、摘要、epoch 通告往返、非阻塞推送与
 * 损坏快照拒绝。
 */
class GrpcSyncTransportTest {
    /** 对端节点 ID。 */
    private static final String PEER = "node-b";
    /** 本端源节点 ID。 */
    private static final String LOCAL = "node-a";
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置：缩小快照分片以覆盖多片重组。 */
    private final RegistryConfig config = RegistryConfig.builder()
            .snapshotChunkBytes(64)
            .clusterSyncPeerQueueCapacity(1)
            .build();
    /** 对端 AP 引擎。 */
    private final ApEngine peerEngine = new ApEngine(PEER, 8L, config, clock, null);
    /** 对端协调器。 */
    private final ApSyncCoordinator peerCoordinator = new ApSyncCoordinator(peerEngine, config, clock);
    /** 对端成员运行时（no-op 传输）。 */
    private final SwimRuntime peerSwim = new SwimRuntime(PEER, "127.0.0.1", 9091, 8L, 8L, config,
            new NoopMembershipTransport(), null, clock);
    /** 对端 gRPC 服务实现。 */
    private final ClusterServiceImpl peerService = new ClusterServiceImpl(peerEngine, config, peerCoordinator,
            new EpochRegistry(), peerSwim, null, clock);
    /** in-process 服务名。 */
    private final String peerServerName = InProcessServerBuilder.generateName();
    /** 对端 gRPC Server。 */
    private Server peerServer;
    /** 损坏快照测试用 gRPC Server。 */
    private Server corruptServer;
    /** 损坏快照测试用通道。 */
    private ManagedChannel corruptChannel;
    /** 被测传输实现。 */
    private GrpcSyncTransport transport;

    /** 启动对端 in-process 服务并注册一个本地实例，作为同步数据源。 */
    @BeforeEach
    void setUp() throws Exception {
        InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        String sessionId = peerEngine.openSession().sessionId();
        peerEngine.register(sessionId, registration);
        peerServer = InProcessServerBuilder.forName(peerServerName)
                .directExecutor()
                .addService(peerService)
                .build()
                .start();
        TestResolver resolver = new TestResolver();
        resolver.registerChannel(PEER, InProcessChannelBuilder.forName(peerServerName).directExecutor().build());
        transport = new GrpcSyncTransport(resolver, config, clock);
    }

    /** 清理传输、解析器、服务端与通道。 */
    @AfterEach
    void tearDown() {
        if (transport != null) {
            transport.close();
        }
        if (peerServer != null) {
            peerServer.shutdownNow();
        }
        if (corruptServer != null) {
            corruptServer.shutdownNow();
        }
        if (corruptChannel != null) {
            corruptChannel.shutdownNow();
        }
    }

    /** 拉取区间增量：返回对端源日志事件与 latestSeq。 */
    @Test
    void pullsChangesFromPeer() {
        SyncBatch batch = transport.pullChanges(PEER,
                new PullChangesCommand(PEER, service, 8L, 0L, 0L, 10));

        assertThat(batch).isNotNull();
        assertThat(batch.sourceNodeId()).isEqualTo(PEER);
        assertThat(batch.epoch()).isEqualTo(8L);
        assertThat(batch.events()).hasSize(1);
        assertThat(batch.events().get(0).changeType()).isEqualTo(ChangeType.REGISTER);
        assertThat(batch.truncated()).isFalse();
    }

    /** 拉取内部快照：多片重组、校验通过并映射回领域快照。 */
    @Test
    void fetchesAndReassemblesInternalSnapshot() {
        InternalApSnapshot snapshot = transport.fetchInternalSnapshot(PEER, service, null);

        assertThat(snapshot).isNotNull();
        assertThat(snapshot.serviceKey()).isEqualTo(service);
        assertThat(snapshot.records().size()).isEqualTo(1);
        SourceAnchor anchor = snapshot.anchors().get(PEER);
        assertThat(anchor).isNotNull();
        assertThat(anchor.epoch()).isEqualTo(8L);
        assertThat(anchor.appliedSeq()).isEqualTo(1L);
    }

    /** 服务摘要：返回对端真实摘要与 anchor。 */
    @Test
    void fetchesServiceDigest() {
        ServiceDigestResult result = transport.serviceDigest(PEER, service);

        assertThat(result).isNotNull();
        assertThat(result.ok()).isTrue();
        assertThat(result.digest()).isNotEmpty();
        assertThat(result.anchors()).containsKey(PEER);
        assertThat(result.apRev()).isGreaterThan(0L);
    }

    /** epoch 通告：首次接受，较小 epoch 回退被拒。 */
    @Test
    void announcesEpochAndReceivesRollbackDecision() {
        EpochAnnounceAck accepted = transport.announceEpoch(PEER,
                new EpochAnnouncement(LOCAL, 20L, 20L, clock.currentTimeMillis()));
        assertThat(accepted).isNotNull();
        assertThat(accepted.accepted()).isTrue();
        assertThat(accepted.recordedEpoch()).isEqualTo(20L);

        EpochAnnounceAck rollback = transport.announceEpoch(PEER,
                new EpochAnnouncement(LOCAL, 19L, 19L, clock.currentTimeMillis()));
        assertThat(rollback).isNotNull();
        assertThat(rollback.accepted()).isFalse();
        assertThat(rollback.recordedEpoch()).isEqualTo(20L);
    }

    /** 非阻塞推送：批次经 ClusterSync 异步发送并最终应用到对端引擎。 */
    @Test
    void pushesBatchAsynchronouslyToPeer() throws Exception {
        // 协议约定：未知 source/epoch 的首条事件必须先做基线快照对齐，不能直接按增量应用。
        // 这里预置对端已对齐的 anchor（epoch=1, appliedSeq=0），模拟 bootstrap 已完成，
        // 从而聚焦验证“异步推送 → ClusterSync → receiveBatch → applyRemoteChange”链路。
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(LOCAL, new SourceAnchor(LOCAL, 1L, 0L, 0L));
        InternalApSnapshot baseline = new InternalApSnapshot(service, 1L,
                PersistentMap.<InstanceKey, InstanceRecord>empty(), PersistentMap.empty(), anchors, 1_000_000L);
        assertThat(peerEngine.installSourceSnapshot(service, LOCAL, baseline)).isTrue();

        InstanceRecord record = InstanceRecord.registered(InstanceKey.of(service, "10.0.0.3", 8080),
                LOCAL + ":1:1", LOCAL, 1L, 1L, "sess",
                InstanceFixtures.registration(service, "10.0.0.3", 8080),
                EventVersion.of(500L, 0L, LOCAL, false), 500L);
        ChangeEvent event = ChangeEvent.forRecord(LOCAL, 1L, 1L, ChangeType.REGISTER, record);
        SyncBatch batch = new SyncBatch(LOCAL, 1L, service, Collections.singletonList(event),
                false, 1L, 1L, 0L);

        boolean accepted = transport.pushBatch(PEER, batch);

        assertThat(accepted).isTrue();
        long deadline = System.currentTimeMillis() + 3_000L;
        while (System.currentTimeMillis() < deadline && peerEngine.record(record.key()) == null) {
            Thread.sleep(10L);
        }
        InstanceRecord synced = peerEngine.record(record.key());
        assertThat(synced).isNotNull();
        assertThat(synced.sourceNodeId()).isEqualTo(LOCAL);
        assertThat(synced.seq()).isEqualTo(1L);
    }

    /** 分片 checksum 不匹配的快照必须整包拒绝，返回 null 让上层重试。 */
    @Test
    void rejectsSnapshotWithCorruptChecksum() throws Exception {
        String corruptName = InProcessServerBuilder.generateName();
        corruptServer = InProcessServerBuilder.forName(corruptName)
                .directExecutor()
                .addService(new ClusterServiceGrpc.ClusterServiceImplBase() {
                    @Override
                    public void fetchInternalSnapshot(FetchInternalSnapshotRequest request,
                                                      StreamObserver<InternalSnapshotChunk> observer) {
                        observer.onNext(InternalSnapshotChunk.newBuilder()
                                .setServiceKey(ProtoConverter.toProto(service))
                                .setSnapshotId("bad")
                                .setChunkIndex(0)
                                .setChunkCount(1)
                                .setChecksum("deadbeef")
                                .setPayload(ByteString.copyFromUtf8("corrupt-payload"))
                                .build());
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
        corruptChannel = InProcessChannelBuilder.forName(corruptName).directExecutor().build();
        TestResolver resolver = new TestResolver();
        resolver.registerChannel("corrupt", corruptChannel);
        GrpcSyncTransport corruptTransport = new GrpcSyncTransport(resolver, config, clock);
        try {
            assertThat(corruptTransport.fetchInternalSnapshot("corrupt", service, null)).isNull();
        } finally {
            corruptTransport.close();
        }
    }

    /** 推送队列满时 pushBatch 立即返回 false 并通过失败回调标记待补拉，不阻塞调用线程。 */
    @Test
    void pushQueueFullFailsFastAndNotifiesListener() throws Exception {
        String slowName = InProcessServerBuilder.generateName();
        Server slowServer = InProcessServerBuilder.forName(slowName)
                .directExecutor()
                .addService(new ClusterServiceGrpc.ClusterServiceImplBase() {
                    @Override
                    public StreamObserver<SyncFrame> clusterSync(StreamObserver<com.meepio.middleware.weaver.proto.SyncAck> observer) {
                        // 故意不完成 ack：让首个批次卡在 drain 线程，队列容量 1 被后续批次填满。
                        return new StreamObserver<SyncFrame>() {
                            @Override
                            public void onNext(SyncFrame value) {
                            }

                            @Override
                            public void onError(Throwable t) {
                            }

                            @Override
                            public void onCompleted() {
                            }
                        };
                    }
                })
                .build()
                .start();
        ManagedChannel slowChannel = InProcessChannelBuilder.forName(slowName).directExecutor().build();
        TestResolver resolver = new TestResolver();
        resolver.registerChannel("slow", slowChannel);
        final List<String> failures = new CopyOnWriteArrayList<String>();
        final AtomicBoolean sawRejected = new AtomicBoolean(false);
        GrpcSyncTransport slowTransport = new GrpcSyncTransport(resolver, config, clock,
                new SyncPushFailureListener() {
                    @Override
                    public void onPushFailed(String peerNodeId, ServiceKey serviceKey, String reason) {
                        failures.add(reason);
                    }
                });
        try {
            SyncBatch batch = new SyncBatch(LOCAL, 1L, service,
                    Collections.<ChangeEvent>emptyList(), false, 0L, 0L, 0L);
            int rejected = 0;
            for (int i = 0; i < 6; i++) {
                if (!slowTransport.pushBatch("slow", batch)) {
                    rejected++;
                    sawRejected.set(true);
                }
            }
            assertThat(rejected).isGreaterThan(0);
            assertThat(failures).anyMatch(reason -> reason.contains("queue full"));
        } finally {
            slowTransport.close();
            slowChannel.shutdownNow();
            slowServer.shutdownNow();
        }
    }

    /** 按节点 ID 返回预置通道的测试解析器。 */
    private static final class TestResolver implements ClusterPeerResolver {
        /** nodeId → 通道。 */
        private final java.util.Map<String, ManagedChannel> channels =
                new java.util.concurrent.ConcurrentHashMap<String, ManagedChannel>();

        private void registerChannel(String nodeId, ManagedChannel channel) {
            channels.put(nodeId, channel);
        }

        @Override
        public PeerEndpoint endpoint(String nodeId) {
            return channels.containsKey(nodeId) ? new PeerEndpoint(nodeId, 9090) : null;
        }

        @Override
        public void register(String nodeId, String host, int port) {
            // 本测试直接预置通道，忽略地址注册。
        }

        @Override
        public boolean registerIfAbsent(String nodeId, String host, int port) {
            return false;
        }

        @Override
        public java.util.Set<String> nodeIds() {
            return channels.keySet();
        }

        @Override
        public ManagedChannel channel(String nodeId) {
            return channels.get(nodeId);
        }

        @Override
        public ManagedChannel channelFor(String host, int port) {
            return channels.get(host);
        }

        @Override
        public void close() {
            // 通道由测试用例统一清理。
        }
    }

    /** 最小成员传输替身：本组用例不触发 SWIM 探测/Gossip。 */
    private static final class NoopMembershipTransport implements MembershipTransport {
        @Override
        public PingResult ping(String targetNodeId, String host, int port, boolean proxy, String requesterNodeId) {
            return PingResult.failure("noop");
        }

        @Override
        public GossipMessage gossip(String peerNodeId, GossipMessage request) {
            return null;
        }
    }
}
