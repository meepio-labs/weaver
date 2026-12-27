package com.meepio.middleware.weaver.server.grpc.service;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.epoch.EpochRegistry;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.MembershipTransport;
import com.meepio.middleware.weaver.ap.membership.swim.PingResult;
import com.meepio.middleware.weaver.ap.membership.swim.SwimRuntime;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.SyncState;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.ap.sync.digest.ServiceDigestCalculator;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.proto.AnnounceEpochRequest;
import com.meepio.middleware.weaver.proto.AnnounceEpochResponse;
import com.meepio.middleware.weaver.proto.ChangeBatch;
import com.meepio.middleware.weaver.proto.EpochAnnounce;
import com.meepio.middleware.weaver.proto.FetchInternalSnapshotRequest;
import com.meepio.middleware.weaver.proto.GossipRequest;
import com.meepio.middleware.weaver.proto.GossipResponse;
import com.meepio.middleware.weaver.proto.InternalApSnapshot;
import com.meepio.middleware.weaver.proto.InternalSnapshotChunk;
import com.meepio.middleware.weaver.proto.PingRequest;
import com.meepio.middleware.weaver.proto.PingResponse;
import com.meepio.middleware.weaver.proto.PullChangesRequest;
import com.meepio.middleware.weaver.proto.ServiceDigestRequest;
import com.meepio.middleware.weaver.proto.ServiceDigestResponse;
import com.meepio.middleware.weaver.proto.SyncAck;
import com.meepio.middleware.weaver.proto.SyncFrame;
import com.meepio.middleware.weaver.server.grpc.mapping.ClusterProtoMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.support.RecordingObserver;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ClusterServiceImpl} 单测：覆盖 epoch 通告接收/回退拒绝、区间增量拉取（含源与 epoch 不匹配
 * 的 truncated 降级）、内部快照分片与校验和、摘要结果、{@code ClusterSync} 的 needSnapshot
 * 登记与回退 ack，以及全部内部 RPC 的 {@code protocol_version} 兼容与拒绝语义。
 */
class ClusterServiceImplTest {
    /** 本节点 ID。 */
    private static final String LOCAL = "node-a";
    /** 本节点 AP epoch。 */
    private static final long LOCAL_EPOCH = 5L;

    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置：缩小快照分片以覆盖多片重组。 */
    private final RegistryConfig config = RegistryConfig.builder().snapshotChunkBytes(64).build();
    /** 本地 AP 引擎。 */
    private final ApEngine engine = new ApEngine(LOCAL, LOCAL_EPOCH, config, clock, null);
    /** 同步协调器。 */
    private final ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, config, clock);
    /** epoch 水位注册表。 */
    private final EpochRegistry epochRegistry = new EpochRegistry();
    /** 成员运行时：使用最小 no-op 传输，仅需满足 ClusterService 的本地状态查询。 */
    private final SwimRuntime swimRuntime = new SwimRuntime(LOCAL, "127.0.0.1", 9090, LOCAL_EPOCH,
            LOCAL_EPOCH, config, new NoopMembershipTransport(), null, clock);
    /** 被测服务实现（pingForwarder=null，本测试不覆盖代理转发）。 */
    private final ClusterServiceImpl serviceImpl = new ClusterServiceImpl(engine, config, coordinator,
            epochRegistry, swimRuntime, null, clock);

    /** 向本地引擎注册一个临时实例，产生 seq=1 的源变更日志。 */
    private void registerLocalInstance() {
        InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        String sessionId = engine.openSession().sessionId();
        engine.register(sessionId, registration);
    }

    /** 断言 AnnounceEpoch 请求成功接受，并触发该服务进入快照对齐态。 */
    @Test
    void announceEpochAcceptedAndTriggersSnapshotSyncPerService() {
        registerLocalInstance();
        AnnounceEpochRequest request = AnnounceEpochRequest.newBuilder()
                .setProtocolVersion(1)
                .setAnnounce(EpochAnnounce.newBuilder()
                        .setNodeId("node-b").setApEpoch(10L).setUpEpoch(10L).setStartedAtMs(clock.currentTimeMillis()))
                .build();
        RecordingObserver<AnnounceEpochResponse> observer = new RecordingObserver<AnnounceEpochResponse>();

        serviceImpl.announceEpoch(request, observer);

        assertThat(observer.completed).isTrue();
        assertThat(observer.error).isNull();
        assertThat(observer.values).hasSize(1);
        assertThat(observer.values.get(0).getAccepted()).isTrue();
        assertThat(observer.values.get(0).getRecordedEpoch()).isEqualTo(10L);
        assertThat(coordinator.status("node-b", service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** epoch 回退必须被拒绝并返回 EPOCH_ROLLBACK，不触发任何状态重置。 */
    @Test
    void announceEpochRollbackRejected() {
        AnnounceEpochRequest first = AnnounceEpochRequest.newBuilder()
                .setAnnounce(EpochAnnounce.newBuilder().setNodeId("node-b").setApEpoch(10L).setUpEpoch(10L))
                .build();
        serviceImpl.announceEpoch(first, new RecordingObserver<AnnounceEpochResponse>());
        AnnounceEpochRequest rollback = AnnounceEpochRequest.newBuilder()
                .setAnnounce(EpochAnnounce.newBuilder().setNodeId("node-b").setApEpoch(9L).setUpEpoch(9L))
                .build();
        RecordingObserver<AnnounceEpochResponse> observer = new RecordingObserver<AnnounceEpochResponse>();

        serviceImpl.announceEpoch(rollback, observer);

        assertThat(observer.values).hasSize(1);
        assertThat(observer.values.get(0).getAccepted()).isFalse();
        assertThat(observer.values.get(0).getRecordedEpoch()).isEqualTo(10L);
        assertThat(observer.values.get(0).getCode())
                .isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.EPOCH_ROLLBACK);
    }

    /** 请求的 source 不是本节点时，返回 truncated 空批次促使对端改为快照对齐。 */
    @Test
    void pullChangesSourceMismatchReturnsTruncated() {
        registerLocalInstance();
        PullChangesRequest request = PullChangesRequest.newBuilder()
                .setSourceNodeId("node-z")
                .setServiceKey(ProtoConverter.toProto(service))
                .setEpoch(LOCAL_EPOCH)
                .setFromSeqExclusive(0L)
                .setMaxCount(10)
                .build();
        RecordingObserver<ChangeBatch> observer = new RecordingObserver<ChangeBatch>();

        serviceImpl.pullChanges(request, observer);

        assertThat(observer.error).isNull();
        assertThat(observer.values).hasSize(1);
        ChangeBatch batch = observer.values.get(0);
        assertThat(batch.getTruncated()).isTrue();
        assertThat(batch.getEventsList()).isEmpty();
        assertThat(batch.getSourceNodeId()).isEqualTo(LOCAL);
        assertThat(batch.getEpoch()).isEqualTo(LOCAL_EPOCH);
    }

    /** 请求 epoch 与本地不一致时，返回带最新 epoch 的 truncated 空批次。 */
    @Test
    void pullChangesEpochMismatchReturnsTruncatedWithLocalEpoch() {
        registerLocalInstance();
        PullChangesRequest request = PullChangesRequest.newBuilder()
                .setSourceNodeId(LOCAL)
                .setServiceKey(ProtoConverter.toProto(service))
                .setEpoch(LOCAL_EPOCH - 1L)
                .setFromSeqExclusive(0L)
                .setMaxCount(10)
                .build();
        RecordingObserver<ChangeBatch> observer = new RecordingObserver<ChangeBatch>();

        serviceImpl.pullChanges(request, observer);

        assertThat(observer.values).hasSize(1);
        assertThat(observer.values.get(0).getTruncated()).isTrue();
        assertThat(observer.values.get(0).getEpoch()).isEqualTo(LOCAL_EPOCH);
    }

    /** 正常区间拉取按 from/to 与 max_count 过滤，返回源端变更事件。 */
    @Test
    void pullChangesReturnsEventsWithinRange() {
        InstanceRegistration first = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRegistration second = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        String sessionId = engine.openSession().sessionId();
        engine.register(sessionId, first);
        engine.register(sessionId, second);
        PullChangesRequest request = PullChangesRequest.newBuilder()
                .setSourceNodeId(LOCAL)
                .setServiceKey(ProtoConverter.toProto(service))
                .setEpoch(LOCAL_EPOCH)
                .setFromSeqExclusive(0L)
                .setToSeqInclusive(1L)
                .setMaxCount(10)
                .build();
        RecordingObserver<ChangeBatch> observer = new RecordingObserver<ChangeBatch>();

        serviceImpl.pullChanges(request, observer);

        assertThat(observer.values).hasSize(1);
        ChangeBatch batch = observer.values.get(0);
        assertThat(batch.getTruncated()).isFalse();
        assertThat(batch.getEventsList()).hasSize(1);
        assertThat(batch.getEvents(0).getSeq()).isEqualTo(1L);
        assertThat(batch.getLatestSeq()).isEqualTo(2L);
    }

    /** 内部快照按配置分片下发：各片 checksum 一致、索引连续，重组的 payload 与整包摘要一致。 */
    @Test
    void fetchInternalSnapshotStreamsValidConsistentChunks() throws Exception {
        registerLocalInstance();
        FetchInternalSnapshotRequest request = FetchInternalSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(service))
                .build();
        RecordingObserver<InternalSnapshotChunk> observer = new RecordingObserver<InternalSnapshotChunk>();

        serviceImpl.fetchInternalSnapshot(request, observer);

        assertThat(observer.error).isNull();
        assertThat(observer.completed).isTrue();
        assertThat(observer.values).isNotEmpty();
        InternalSnapshotChunk first = observer.values.get(0);
        int declaredCount = first.getChunkCount();
        String checksum = first.getChecksum();
        assertThat(observer.values).hasSize(declaredCount);
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        for (int i = 0; i < declaredCount; i++) {
            InternalSnapshotChunk chunk = observer.values.get(i);
            assertThat(chunk.getChunkIndex()).isEqualTo(i);
            assertThat(chunk.getChunkCount()).isEqualTo(declaredCount);
            assertThat(chunk.getChecksum()).isEqualTo(checksum);
            payload.write(chunk.getPayload().toByteArray());
        }
        byte[] full = payload.toByteArray();
        assertThat(StableSerializer.sha256Hex(full)).isEqualTo(checksum);
        InternalApSnapshot snapshot = InternalApSnapshot.parseFrom(full);
        assertThat(snapshot.getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(snapshot.getRecordsCount()).isEqualTo(1);
        assertThat(snapshot.getAnchorsCount()).isEqualTo(1);
        assertThat(snapshot.getAnchors(0).getSourceNodeId()).isEqualTo(LOCAL);
    }

    /** 指定 source scope 时，快照只包含该 source 的记录与 anchor。 */
    @Test
    void fetchInternalSnapshotCanScopeToSingleSource() throws Exception {
        registerLocalInstance();
        com.meepio.middleware.weaver.ap.model.instance.InstanceRecord remote =
                com.meepio.middleware.weaver.ap.model.instance.InstanceRecord.registered(
                        com.meepio.middleware.weaver.ap.model.instance.InstanceKey.of(service, "10.0.0.9", 9090),
                        "node-b:2:1", "node-b", 2L, 1L, "remote-sess",
                        InstanceFixtures.registration(service, "10.0.0.9", 9090),
                        com.meepio.middleware.weaver.ap.model.instance.EventVersion.of(10L, 0L, "node-b", false), 10L);
        engine.applyRemoteChange(com.meepio.middleware.weaver.ap.model.change.ChangeEvent.forRecord(
                "node-b", 2L, 1L, com.meepio.middleware.weaver.ap.model.change.ChangeType.REGISTER, remote));
        FetchInternalSnapshotRequest request = FetchInternalSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(service))
                .setSourceNodeId("node-b")
                .build();
        RecordingObserver<InternalSnapshotChunk> observer = new RecordingObserver<InternalSnapshotChunk>();

        serviceImpl.fetchInternalSnapshot(request, observer);

        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        for (InternalSnapshotChunk chunk : observer.values) {
            payload.write(chunk.getPayload().toByteArray());
        }
        InternalApSnapshot snapshot = InternalApSnapshot.parseFrom(payload.toByteArray());
        assertThat(snapshot.getRecordsCount()).isEqualTo(1);
        assertThat(snapshot.getRecords(0).getSourceNodeId()).isEqualTo("node-b");
        assertThat(snapshot.getAnchorsCount()).isEqualTo(1);
        assertThat(snapshot.getAnchors(0).getSourceNodeId()).isEqualTo("node-b");
    }

    /** 服务摘要与本地快照的真实摘要一致，并回带当前 anchor 与 epoch/apRev。 */
    @Test
    void serviceDigestMatchesLocalSnapshotDigestAndReturnsAnchors() {
        registerLocalInstance();
        String expected = ServiceDigestCalculator.digest(engine.captureInternalSnapshot(service));
        ServiceDigestRequest request = ServiceDigestRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(service))
                .build();
        RecordingObserver<ServiceDigestResponse> observer = new RecordingObserver<ServiceDigestResponse>();

        serviceImpl.serviceDigest(request, observer);

        assertThat(observer.values).hasSize(1);
        ServiceDigestResponse response = observer.values.get(0);
        assertThat(response.getDigest()).isEqualTo(expected);
        assertThat(response.getAnchorsCount()).isEqualTo(1);
        assertThat(response.getAnchors(0).getSourceNodeId()).isEqualTo(LOCAL);
        assertThat(response.getAnchors(0).getEpoch()).isEqualTo(LOCAL_EPOCH);
        assertThat(response.getAnchors(0).getAppliedSeq()).isEqualTo(1L);
        assertThat(response.getApRev()).isGreaterThan(0L);
    }

    /** ClusterSync 批次声明 needSnapshot 时：回 OK ack 并登记快照对齐待办。 */
    @Test
    void clusterSyncNeedSnapshotRegistersSnapshotRequest() {
        RecordingObserver<SyncAck> ackObserver = new RecordingObserver<SyncAck>();
        StreamObserver<SyncFrame> requestObserver = serviceImpl.clusterSync(ackObserver);
        ChangeBatch truncated = ChangeBatch.newBuilder()
                .setSourceNodeId("node-b")
                .setEpoch(1L)
                .setServiceKey(ProtoConverter.toProto(service))
                .setTruncated(true)
                .build();

        requestObserver.onNext(SyncFrame.newBuilder().addBatches(truncated).build());
        requestObserver.onCompleted();

        assertThat(ackObserver.values).hasSize(1);
        assertThat(ackObserver.values.get(0).getCode())
                .isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.OK);
        assertThat(coordinator.hasPendingWork()).isTrue();
        assertThat(coordinator.pendingKeys()).contains(
                new ApSyncCoordinator.PeerServiceKey("node-b", service));
    }

    /** ClusterSync 收到 epoch 回退帧：回 EPOCH_ROLLBACK ack 且不应用同帧批次。 */
    @Test
    void clusterSyncRejectsEpochRollbackFrame() {
        EpochAnnounce first = EpochAnnounce.newBuilder()
                .setNodeId("node-b").setApEpoch(10L).setUpEpoch(10L).build();
        serviceImpl.announceEpoch(AnnounceEpochRequest.newBuilder().setAnnounce(first).build(),
                new RecordingObserver<AnnounceEpochResponse>());
        RecordingObserver<SyncAck> ackObserver = new RecordingObserver<SyncAck>();
        StreamObserver<SyncFrame> requestObserver = serviceImpl.clusterSync(ackObserver);
        SyncFrame frame = SyncFrame.newBuilder()
                .setEpochAnnounce(EpochAnnounce.newBuilder()
                        .setNodeId("node-b").setApEpoch(9L).setUpEpoch(9L).build())
                .addBatches(ChangeBatch.newBuilder()
                        .setSourceNodeId("node-b").setEpoch(9L)
                        .setServiceKey(ProtoConverter.toProto(service)).build())
                .build();

        requestObserver.onNext(frame);

        assertThat(ackObserver.values).hasSize(1);
        assertThat(ackObserver.values.get(0).getCode())
                .isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.EPOCH_ROLLBACK);
        assertThat(coordinator.hasPendingWork()).isFalse();
    }

    /**
     * 协议版本校验：所有内部 RPC 在请求携带高于服务端 {@code protocolVersion} 的版本时，
     * 必须返回 {@code UNSUPPORTED_VERSION} 且不修改任何本地状态，保证滚动升级期不误应用高版本语义。
     */
    @Test
    void rejectsUnsupportedProtocolVersionAcrossInternalRpcs() {
        int futureVersion = config.protocolVersion() + 1;
        com.meepio.middleware.weaver.proto.ErrorCode unsupported =
                com.meepio.middleware.weaver.proto.ErrorCode.UNSUPPORTED_VERSION;

        // 1. AnnounceEpoch：accepted=false，code=UNSUPPORTED_VERSION，且不写入 epoch 水位。
        RecordingObserver<AnnounceEpochResponse> announceObserver =
                new RecordingObserver<AnnounceEpochResponse>();
        serviceImpl.announceEpoch(AnnounceEpochRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .setAnnounce(EpochAnnounce.newBuilder().setNodeId("node-b").setApEpoch(11L).setUpEpoch(11L))
                .build(), announceObserver);
        assertThat(announceObserver.values).hasSize(1);
        assertThat(announceObserver.values.get(0).getAccepted()).isFalse();
        assertThat(announceObserver.values.get(0).getCode()).isEqualTo(unsupported);
        assertThat(coordinator.hasPendingWork()).isFalse();

        // 2. Ping：返回携带错误码的响应，不返回本节点成员状态。
        RecordingObserver<PingResponse> pingObserver = new RecordingObserver<PingResponse>();
        serviceImpl.ping(PingRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .setTargetNodeId(LOCAL)
                .build(), pingObserver);
        assertThat(pingObserver.values).hasSize(1);
        assertThat(pingObserver.values.get(0).getCode()).isEqualTo(unsupported);

        // 3. Gossip：以 gRPC 状态错误终止调用。
        RecordingObserver<GossipResponse> gossipObserver = new RecordingObserver<GossipResponse>();
        serviceImpl.gossip(GossipRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .build(), gossipObserver);
        assertThat(gossipObserver.error).isNotNull();
        assertThat(gossipObserver.values).isEmpty();

        // 4. ClusterSync：单帧回 UNSUPPORTED_VERSION ack，且不登记快照对齐。
        RecordingObserver<SyncAck> ackObserver = new RecordingObserver<SyncAck>();
        StreamObserver<SyncFrame> syncStream = serviceImpl.clusterSync(ackObserver);
        syncStream.onNext(SyncFrame.newBuilder()
                .setProtocolVersion(futureVersion)
                .addBatches(ChangeBatch.newBuilder()
                        .setSourceNodeId("node-b").setEpoch(1L)
                        .setServiceKey(ProtoConverter.toProto(service)).build())
                .build());
        assertThat(ackObserver.values).hasSize(1);
        assertThat(ackObserver.values.get(0).getCode()).isEqualTo(unsupported);
        assertThat(coordinator.hasPendingWork()).isFalse();

        // 5. PullChanges：以 gRPC 状态错误终止流，不返回任何批次。
        RecordingObserver<ChangeBatch> pullObserver = new RecordingObserver<ChangeBatch>();
        serviceImpl.pullChanges(PullChangesRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .setSourceNodeId(LOCAL)
                .setServiceKey(ProtoConverter.toProto(service))
                .setEpoch(LOCAL_EPOCH)
                .build(), pullObserver);
        assertThat(pullObserver.error).isNotNull();
        assertThat(pullObserver.values).isEmpty();

        // 6. FetchInternalSnapshot：以 gRPC 状态错误终止流，不返回任何分片。
        RecordingObserver<InternalSnapshotChunk> snapshotObserver =
                new RecordingObserver<InternalSnapshotChunk>();
        serviceImpl.fetchInternalSnapshot(FetchInternalSnapshotRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .setServiceKey(ProtoConverter.toProto(service))
                .build(), snapshotObserver);
        assertThat(snapshotObserver.error).isNotNull();
        assertThat(snapshotObserver.values).isEmpty();

        // 7. ServiceDigest：返回带错误码的失败响应。
        RecordingObserver<ServiceDigestResponse> digestObserver =
                new RecordingObserver<ServiceDigestResponse>();
        serviceImpl.serviceDigest(ServiceDigestRequest.newBuilder()
                .setProtocolVersion(futureVersion)
                .setServiceKey(ProtoConverter.toProto(service))
                .build(), digestObserver);
        assertThat(digestObserver.values).hasSize(1);
        assertThat(digestObserver.values.get(0).getCode()).isEqualTo(unsupported);
    }

    /** 版本 0（旧节点未携带 protocol_version 字段）按兼容处理，epoch 通告仍可正常接受。 */
    @Test
    void zeroProtocolVersionTreatedAsCompatible() {
        AnnounceEpochRequest request = AnnounceEpochRequest.newBuilder()
                .setProtocolVersion(0)
                .setAnnounce(EpochAnnounce.newBuilder().setNodeId("node-b").setApEpoch(12L).setUpEpoch(12L))
                .build();
        RecordingObserver<AnnounceEpochResponse> observer = new RecordingObserver<AnnounceEpochResponse>();

        serviceImpl.announceEpoch(request, observer);

        assertThat(observer.values).hasSize(1);
        assertThat(observer.values.get(0).getAccepted()).isTrue();
        assertThat(observer.values.get(0).getCode())
                .isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.OK);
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
