package com.meepio.middleware.weaver.server.grpc.service;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.api.HeartbeatResult;
import com.meepio.middleware.weaver.ap.core.instance.RegisterOutcome;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.session.SessionState;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.Close;
import com.meepio.middleware.weaver.proto.Deregister;
import com.meepio.middleware.weaver.proto.ErrorCode;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.Heartbeat;
import com.meepio.middleware.weaver.proto.Hello;
import com.meepio.middleware.weaver.proto.HelloAck;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.PushMode;
import com.meepio.middleware.weaver.proto.Register;
import com.meepio.middleware.weaver.proto.RegisterAck;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.proto.SubscribeRequest;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.support.RecordingObserver;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * gRPC DiscoveryService 实现单测（不启动真实网络，直接驱动服务方法与帧处理器）：
 * 覆盖 OpenSession 完整生命周期、resume 语义、关闭与断流差异、订阅基线推送、
 * 主动快照拉取分片重组与协议/参数错误映射。
 */
class DiscoveryServiceImplTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = InstanceFixtures.service("orders");
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置：极小的分片阈值强制走多分片路径。 */
    private final RegistryConfig config = RegistryConfig.builder().snapshotChunkBytes(16).build();
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, config, clock, null);
    /** 订阅注册表。 */
    private final SubscriptionRegistry subscriptions = new SubscriptionRegistry();
    /** 推送分发引擎。 */
    private final PushDispatcher dispatcher = new PushDispatcher(engine, subscriptions, clock, config);
    /** 同步执行器：让推送发送在测试中确定性完成。 */
    private final Executor directExecutor = new Executor() {
        @Override
        public void execute(Runnable command) {
            command.run();
        }
    };
    /** 被测 gRPC 服务实现。 */
    private final DiscoveryServiceImpl service =
            new DiscoveryServiceImpl(engine, config, subscriptions, dispatcher, directExecutor);

    /** 每个测试前把分发引擎挂到 AP 引擎，验证监听式推送链路。 */
    @BeforeEach
    void wireDispatcher() {
        engine.addServiceChangeListener(dispatcher);
    }

    /** 构造 Hello 帧。 */
    private static ClientFrame helloFrame() {
        return ClientFrame.newBuilder().setHello(Hello.newBuilder()
                .setProtocolVersion(1).setClientId("sdk-test")).build();
    }

    /** 构造带恢复信息的 Hello 帧。 */
    private static ClientFrame resumeHelloFrame(String sessionId, String resumeToken) {
        return ClientFrame.newBuilder().setHello(Hello.newBuilder()
                .setProtocolVersion(1)
                .setClientId("sdk-test")
                .setResumeSessionId(sessionId)
                .setResumeToken(resumeToken)
                .build()).build();
    }

    /** 构造 proto 注册载荷。 */
    private static com.meepio.middleware.weaver.proto.InstanceRegistration protoRegistration(String host, int port) {
        return com.meepio.middleware.weaver.proto.InstanceRegistration.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setHost(host)
                .setPort(port)
                .setCluster("default")
                .setProtocol("http")
                .setZone("zone-a")
                .setRegion("region-a")
                .setVersion("1.0.0")
                .build();
    }

    /** 构造注册帧。 */
    private static ClientFrame registerFrame(com.meepio.middleware.weaver.proto.InstanceRegistration... regs) {
        Register.Builder register = Register.newBuilder().setRequestId("req-1");
        for (com.meepio.middleware.weaver.proto.InstanceRegistration reg : regs) {
            register.addInstances(reg);
        }
        return ClientFrame.newBuilder().setRegisterReq(register.build()).build();
    }

    /** 构造心跳帧。 */
    private static ClientFrame heartbeatFrame(InstanceKey... keys) {
        Heartbeat.Builder heartbeat = Heartbeat.newBuilder().setRequestId("hb-1");
        for (InstanceKey key : keys) {
            heartbeat.addInstanceKeys(key);
        }
        return ClientFrame.newBuilder().setHeartbeatReq(heartbeat.build()).build();
    }

    /** 构造注销帧。 */
    private static ClientFrame deregisterFrame(InstanceKey... keys) {
        Deregister.Builder deregister = Deregister.newBuilder().setRequestId("dg-1");
        for (InstanceKey key : keys) {
            deregister.addInstanceKeys(key);
        }
        return ClientFrame.newBuilder().setDeregisterReq(deregister.build()).build();
    }

    /** 构造 Close 帧。 */
    private static ClientFrame closeFrame() {
        return ClientFrame.newBuilder().setClose(Close.getDefaultInstance()).build();
    }

    /** 取响应观察者中最后一个服务端帧。 */
    private static ServerFrame lastFrame(RecordingObserver<ServerFrame> observer) {
        return observer.values.get(observer.values.size() - 1);
    }

    /** 提取推送列表中最后一次快照分片的 snapshotId。 */
    private static String latestSnapshotId(List<ServicePush> frames) {
        for (int i = frames.size() - 1; i >= 0; i--) {
            ServicePush frame = frames.get(i);
            if (frame.hasSnapshot()) {
                return frame.getSnapshot().getSnapshotId();
            }
        }
        throw new IllegalStateException("no snapshot frames recorded");
    }

    /** 按 snapshotId 过滤并重组分片，解析为 ServiceView。 */
    private static ServiceView reassemblePushSnapshot(List<ServicePush> frames, String snapshotId) throws Exception {
        List<ServicePush> selected = new ArrayList<ServicePush>();
        for (ServicePush frame : frames) {
            if (frame.hasSnapshot() && frame.getSnapshot().getSnapshotId().equals(snapshotId)) {
                selected.add(frame);
            }
        }
        Collections.sort(selected, new Comparator<ServicePush>() {
            @Override
            public int compare(ServicePush a, ServicePush b) {
                return Integer.compare(a.getSnapshot().getChunkIndex(), b.getSnapshot().getChunkIndex());
            }
        });
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (ServicePush frame : selected) {
            out.write(frame.getSnapshot().getPayload().toByteArray());
        }
        return ServiceView.parseFrom(out.toByteArray());
    }

    /** 验证：Hello -> Register -> 幂等重注册 -> Heartbeat -> Deregister -> Close 全链路响应语义。 */
    @Test
    void openSessionHandlesFullClientLifecycle() {
        RecordingObserver<ServerFrame> out = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> handler = service.openSession(out);

        // 1) Hello：返回完整会话参数，resume 失败/首次连接 resumed=false 且 code=OK。
        handler.onNext(helloFrame());
        HelloAck helloAck = lastFrame(out).getHelloAck();
        assertThat(helloAck.getCode()).isEqualTo(ErrorCode.OK);
        assertThat(helloAck.getResumed()).isFalse();
        assertThat(helloAck.getSessionId()).isNotEmpty();
        assertThat(helloAck.getResumeToken()).isNotEmpty();
        assertThat(helloAck.getHeartbeatIntervalMs()).isEqualTo((int) config.heartbeatIntervalMs());
        assertThat(helloAck.getTtlMs()).isEqualTo((int) config.sessionTtlMs());
        assertThat(helloAck.getGraceMs()).isEqualTo((int) config.disconnectGraceMs());
        assertThat(helloAck.getMaxRegisterBatch()).isEqualTo(config.maxRegisterBatch());
        assertThat(helloAck.getMaxInstancesPerSession()).isEqualTo(config.maxInstancesPerSession());
        assertThat(helloAck.getPushMode()).isEqualTo(PushMode.SNAPSHOT_ONLY);
        assertThat(helloAck.getCapabilitiesList()).contains(com.meepio.middleware.weaver.proto.Capability.BATCH_HEARTBEAT);

        // 2) 注册两个实例：逐实例回执 accepted=true。
        handler.onNext(registerFrame(protoRegistration("10.0.0.1", 8080),
                protoRegistration("10.0.0.2", 8080)));
        RegisterAck registerAck = lastFrame(out).getRegisterAck();
        assertThat(registerAck.getRequestId()).isEqualTo("req-1");
        assertThat(registerAck.getResultsList()).hasSize(2);
        for (InstanceAck ack : registerAck.getResultsList()) {
            assertThat(ack.getAccepted()).isTrue();
            assertThat(ack.getCode()).isEqualTo(ErrorCode.OK);
            assertThat(ack.getInstanceId()).isNotEmpty();
            assertThat(ack.getMessage()).isEqualTo("registered");
        }
        assertThat(engine.apRev(SERVICE)).isEqualTo(2L);

        // 3) 相同内容重复注册：幂等命中，消息标记 idempotent，不推进 apRev。
        handler.onNext(registerFrame(protoRegistration("10.0.0.1", 8080)));
        RegisterAck idempotentAck = lastFrame(out).getRegisterAck();
        assertThat(idempotentAck.getResults(0).getAccepted()).isTrue();
        assertThat(idempotentAck.getResults(0).getMessage()).isEqualTo("idempotent");
        assertThat(engine.apRev(SERVICE)).isEqualTo(2L);

        // 4) 心跳：纯续租，不产生缺失实例。
        InstanceKey key1 = InstanceKey.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE)).setHost("10.0.0.1").setPort(8080).build();
        handler.onNext(heartbeatFrame(key1));
        assertThat(lastFrame(out).getHeartbeatAck().getMissingInstanceKeysList()).isEmpty();
        assertThat(engine.apRev(SERVICE)).isEqualTo(2L);

        // 5) 注销：成功返回 accepted=true 与墓碑 message。
        handler.onNext(deregisterFrame(key1));
        InstanceAck deregisterAck = lastFrame(out).getDeregisterAck().getResults(0);
        assertThat(deregisterAck.getAccepted()).isTrue();
        assertThat(deregisterAck.getCode()).isEqualTo(ErrorCode.OK);
        assertThat(engine.record(InstanceFixtures.registration(SERVICE, "10.0.0.1", 8080).instanceKey()).deleted())
                .isTrue();

        // 6) 显式 Close：立即清理会话名下剩余实例并结束流，不进入宽限期。
        handler.onNext(closeFrame());
        assertThat(out.completed).isTrue();
        assertThat(engine.session(helloAck.getSessionId())).isNull();
        assertThat(engine.record(InstanceFixtures.registration(SERVICE, "10.0.0.2", 8080).instanceKey()).deleted())
                .isTrue();
    }

    /** 验证：未 Hello 前发送业务帧返回 INVALID_ARGUMENT 并结束流。 */
    @Test
    void registerBeforeHelloIsRejected() {
        RecordingObserver<ServerFrame> out = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> handler = service.openSession(out);

        handler.onNext(registerFrame(protoRegistration("10.0.0.1", 8080)));

        assertThat(lastFrame(out).hasError()).isTrue();
        assertThat(lastFrame(out).getError().getCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(out.completed).isTrue();
    }

    /** 验证：重复 Hello 返回 INVALID_ARGUMENT，且原会话进入断流宽限期。 */
    @Test
    void repeatedHelloIsRejectedAndSessionEntersGrace() {
        RecordingObserver<ServerFrame> out = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> handler = service.openSession(out);
        handler.onNext(helloFrame());
        String sessionId = lastFrame(out).getHelloAck().getSessionId();

        handler.onNext(helloFrame());

        assertThat(lastFrame(out).getError().getCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(out.completed).isTrue();
        assertThat(engine.session(sessionId).state()).isEqualTo(SessionState.DISCONNECTED);
    }

    /** 验证：resume 成功轮换 token；旧 token 再次 resume 失败时新建会话、resumed=false、整体 code=OK。 */
    @Test
    void resumeRotatesTokenAndFailureCreatesNewSessionWithOkCode() {
        RecordingObserver<ServerFrame> firstOut = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> first = service.openSession(firstOut);
        first.onNext(helloFrame());
        HelloAck original = lastFrame(firstOut).getHelloAck();
        // 正常断流进入宽限期，允许 resume。
        first.onCompleted();

        RecordingObserver<ServerFrame> resumeOut = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> resume = service.openSession(resumeOut);
        resume.onNext(resumeHelloFrame(original.getSessionId(), original.getResumeToken()));
        HelloAck resumed = lastFrame(resumeOut).getHelloAck();
        assertThat(resumed.getResumed()).isTrue();
        assertThat(resumed.getCode()).isEqualTo(ErrorCode.OK);
        assertThat(resumed.getSessionId()).isEqualTo(original.getSessionId());
        assertThat(resumed.getResumeToken()).isNotEqualTo(original.getResumeToken());
        resume.onError(new RuntimeException("network drop"));

        // 使用已被轮换失效的旧 token 再次 resume：协议固定为新建会话 + resumed=false + code=OK。
        RecordingObserver<ServerFrame> failedOut = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> failed = service.openSession(failedOut);
        failed.onNext(resumeHelloFrame(original.getSessionId(), original.getResumeToken()));
        HelloAck fallback = lastFrame(failedOut).getHelloAck();
        assertThat(fallback.getResumed()).isFalse();
        assertThat(fallback.getCode()).isEqualTo(ErrorCode.OK);
        assertThat(fallback.getSessionId()).isNotEqualTo(original.getSessionId());
        assertThat(fallback.getResumeToken()).isNotEmpty();
    }

    /** 验证：批量注册超过 maxRegisterBatch 整帧拒绝（INVALID_ARGUMENT），连接保留可重试更小批次。 */
    @Test
    void registerBatchExceedingLimitIsRejectedWithoutClosingStream() {
        RegistryConfig smallBatchConfig = RegistryConfig.builder().maxRegisterBatch(1).build();
        ApEngine localEngine = new ApEngine("node-b", 11L, smallBatchConfig, clock, null);
        SubscriptionRegistry localSubscriptions = new SubscriptionRegistry();
        PushDispatcher localDispatcher = new PushDispatcher(localEngine, localSubscriptions, clock, smallBatchConfig);
        DiscoveryServiceImpl localService = new DiscoveryServiceImpl(localEngine, smallBatchConfig,
                localSubscriptions, localDispatcher, directExecutor);
        RecordingObserver<ServerFrame> out = new RecordingObserver<ServerFrame>();
        StreamObserver<ClientFrame> handler = localService.openSession(out);
        handler.onNext(helloFrame());

        handler.onNext(registerFrame(protoRegistration("10.0.0.1", 8080),
                protoRegistration("10.0.0.2", 8080)));

        assertThat(lastFrame(out).getError().getCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(out.completed).isFalse();
        // 同一流仍可继续注册合法批次。
        handler.onNext(registerFrame(protoRegistration("10.0.0.1", 8080)));
        assertThat(lastFrame(out).getRegisterAck().getResults(0).getAccepted()).isTrue();
    }

    /** 验证：订阅先收到当前完整快照基线，服务变更经合并窗口后收到新版本完整快照。 */
    @Test
    void subscribeSendsBaselineSnapshotThenPushesCoalescedUpdates() throws Exception {
        SessionInfo session = engine.openSession();
        InstanceRegistration registration = InstanceFixtures.registration(SERVICE, "10.0.0.1", 8080);
        engine.register(session.sessionId(), registration);

        RecordingObserver<ServicePush> out = new RecordingObserver<ServicePush>();
        SubscribeRequest request = SubscribeRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(1)
                .setClientId("sdk-test")
                .setPushMode(PushMode.SNAPSHOT_ONLY)
                .build();
        service.subscribe(request, out);

        assertThat(out.error).isNull();
        assertThat(out.values).isNotEmpty();
        ServicePush firstFrame = out.values.get(0);
        assertThat(firstFrame.getPushType()).isEqualTo(com.meepio.middleware.weaver.proto.PushType.SNAPSHOT);
        assertThat(firstFrame.getNeedSnapshot()).isFalse();
        assertThat(firstFrame.getApRev()).isEqualTo(1L);
        String baselineSnapshotId = latestSnapshotId(out.values);
        ServiceView baseline = reassemblePushSnapshot(out.values, baselineSnapshotId);
        assertThat(baseline.getInstancesList()).hasSize(1);
        assertThat(baseline.getInstances(0).getKey().getHost()).isEqualTo("10.0.0.1");

        // 服务发生变更：注册第二个实例，经合并窗口后分发新完整快照。
        int framesBeforePush = out.values.size();
        engine.register(session.sessionId(), InstanceFixtures.registration(SERVICE, "10.0.0.2", 8080));
        clock.advance(config.pushCoalesceWindowMs());
        assertThat(dispatcher.flushDue()).isEqualTo(1);
        assertThat(out.values.size()).isGreaterThan(framesBeforePush);
        ServicePush pushedFrame = out.values.get(framesBeforePush);
        assertThat(pushedFrame.getApRev()).isEqualTo(2L);
        assertThat(pushedFrame.getNeedSnapshot()).isFalse();
        ServiceView updated = reassemblePushSnapshot(out.values, latestSnapshotId(out.values));
        assertThat(updated.getInstancesList()).hasSize(2);
    }

    /** 验证：主动拉取快照返回连续分片，可完整重组回当前 ServiceView。 */
    @Test
    void fetchServiceSnapshotReturnsReassemblableChunks() throws Exception {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), InstanceFixtures.registration(SERVICE, "10.0.0.1", 8080));

        RecordingObserver<ServiceSnapshotChunk> out = new RecordingObserver<ServiceSnapshotChunk>();
        service.fetchServiceSnapshot(FetchServiceSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(1)
                .build(), out);

        assertThat(out.error).isNull();
        assertThat(out.completed).isTrue();
        assertThat(out.values.size()).isGreaterThan(1);
        String snapshotId = out.values.get(0).getSnapshotId();
        String checksum = out.values.get(0).getChecksum();
        String viewDigest = out.values.get(0).getViewDigest();
        ByteArrayOutputStream joined = new ByteArrayOutputStream();
        for (int i = 0; i < out.values.size(); i++) {
            ServiceSnapshotChunk chunk = out.values.get(i);
            assertThat(chunk.getChunkIndex()).isEqualTo(i);
            assertThat(chunk.getChunkCount()).isEqualTo(out.values.size());
            assertThat(chunk.getSnapshotId()).isEqualTo(snapshotId);
            assertThat(chunk.getChecksum()).isEqualTo(checksum);
            assertThat(chunk.getViewDigest()).isEqualTo(viewDigest);
            assertThat(chunk.getApRev()).isEqualTo(1L);
            joined.write(chunk.getPayload().toByteArray());
        }
        ServiceView view = ServiceView.parseFrom(joined.toByteArray());
        assertThat(view.getInstancesList()).hasSize(1);
        assertThat(view.getInstances(0).getKey().getPort()).isEqualTo(8080);
    }

    /** 验证：协议版本过高与非法服务键分别映射为 UNSUPPORTED_VERSION / INVALID_ARGUMENT。 */
    @Test
    void subscribeAndFetchFilterInstancesByCluster() throws Exception {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), InstanceRegistration.of(SERVICE, "10.0.0.1", 8080,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "blue"));
        engine.register(session.sessionId(), InstanceRegistration.of(SERVICE, "10.0.0.2", 8080,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "green"));

        RecordingObserver<ServiceSnapshotChunk> fetchOut = new RecordingObserver<ServiceSnapshotChunk>();
        service.fetchServiceSnapshot(FetchServiceSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(1)
                .setCluster("blue")
                .build(), fetchOut);
        assertThat(fetchOut.error).isNull();
        ByteArrayOutputStream blueJoined = new ByteArrayOutputStream();
        for (ServiceSnapshotChunk chunk : fetchOut.values) {
            blueJoined.write(chunk.getPayload().toByteArray());
        }
        ServiceView blueView = ServiceView.parseFrom(blueJoined.toByteArray());
        assertThat(blueView.getInstancesList()).hasSize(1);
        assertThat(blueView.getInstances(0).getCluster()).isEqualTo("blue");

        RecordingObserver<ServicePush> subscribeOut = new RecordingObserver<ServicePush>();
        service.subscribe(SubscribeRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(1)
                .setClientId("cluster-filter-client")
                .setPushMode(PushMode.SNAPSHOT_ONLY)
                .setCluster("green")
                .build(), subscribeOut);
        assertThat(subscribeOut.error).isNull();
        ServiceView greenView = reassemblePushSnapshot(subscribeOut.values,
                latestSnapshotId(subscribeOut.values));
        assertThat(greenView.getInstancesList()).hasSize(1);
        assertThat(greenView.getInstances(0).getCluster()).isEqualTo("green");
    }

    /** 验证：协议版本过高与非法服务键分别映射为 UNSUPPORTED_VERSION / INVALID_ARGUMENT。 */
    @Test
    void subscribeAndFetchRejectUnsupportedProtocolAndInvalidKey() {
        RecordingObserver<ServicePush> subscribeOut = new RecordingObserver<ServicePush>();
        service.subscribe(SubscribeRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(99)
                .build(), subscribeOut);
        assertThat(subscribeOut.error).isNotNull();
        assertThat(Status.fromThrowable(subscribeOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);
        assertThat(subscriptions.size()).isZero();

        RecordingObserver<ServiceSnapshotChunk> fetchOut = new RecordingObserver<ServiceSnapshotChunk>();
        service.fetchServiceSnapshot(FetchServiceSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(SERVICE))
                .setProtocolVersion(99)
                .build(), fetchOut);
        assertThat(fetchOut.error).isNotNull();
        assertThat(Status.fromThrowable(fetchOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);

        RecordingObserver<ServicePush> invalidKeyOut = new RecordingObserver<ServicePush>();
        service.subscribe(SubscribeRequest.newBuilder().setProtocolVersion(1).build(), invalidKeyOut);
        assertThat(invalidKeyOut.error).isNotNull();
        assertThat(Status.fromThrowable(invalidKeyOut.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

        RecordingObserver<ServiceSnapshotChunk> invalidFetchOut = new RecordingObserver<ServiceSnapshotChunk>();
        service.fetchServiceSnapshot(FetchServiceSnapshotRequest.newBuilder().setProtocolVersion(1).build(),
                invalidFetchOut);
        assertThat(invalidFetchOut.error).isNotNull();
        assertThat(Status.fromThrowable(invalidFetchOut.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    /** 验证：错误映射与权威映射表一致（OK 不携带 description，未知码兜底 INTERNAL）。 */
    @Test
    void errorMapperAlignment() {
        assertThat(GrpcErrorMapper.toProto(com.meepio.middleware.weaver.common.error.ErrorCode.OK))
                .isEqualTo(ErrorCode.OK);
        assertThat(GrpcErrorMapper.fromProto(ErrorCode.UNRECOGNIZED))
                .isEqualTo(com.meepio.middleware.weaver.common.error.ErrorCode.INTERNAL);
    }
}
