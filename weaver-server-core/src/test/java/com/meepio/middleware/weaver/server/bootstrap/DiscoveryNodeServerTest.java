package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.Close;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.ErrorCode;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.Heartbeat;
import com.meepio.middleware.weaver.proto.HeartbeatAck;
import com.meepio.middleware.weaver.proto.Hello;
import com.meepio.middleware.weaver.proto.HelloAck;
import com.meepio.middleware.weaver.proto.PushMode;
import com.meepio.middleware.weaver.proto.PushType;
import com.meepio.middleware.weaver.proto.Register;
import com.meepio.middleware.weaver.proto.RegisterAck;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.SubscribeRequest;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DiscoveryNodeServer} 端到端集成测试：通过 in-process transport 启动真实 gRPC Server，
 * 验证会话全链路（Hello/Register/Heartbeat/Close）、主动快照拉取与订阅首帧基线。
 *
 * <p>时间通过 {@link ManualClock} 注入，不依赖真实等待；所有阻塞等待都有超时保护。</p>
 */
class DiscoveryNodeServerTest {
    /** 端到端异步回调等待上限（秒）。 */
    private static final long AWAIT_SECONDS = 5L;

    /** 验证：服务启动后可完成客户端会话、快照拉取与订阅基线。 */
    @Test
    void servesSessionSnapshotAndSubscribeEndToEnd() throws Exception {
        ManualClock clock = new ManualClock(1_000_000L);
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-e2e")
                .epoch(7L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, clock);
        ManagedChannel channel = null;
        try {
            // 使用 in-process transport 避免测试依赖真实网络端口；装配与线上 Netty 路径完全一致。
            String serverName = InProcessServerBuilder.generateName();
            server.startOn(InProcessServerBuilder.forName(serverName).directExecutor());
            channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();

            // 1. OpenSession：Hello 握手，校验回执中的会话参数与默认配置一致。
            final BlockingQueue<Object> inbound = new LinkedBlockingQueue<Object>();
            final CountDownLatch completed = new CountDownLatch(1);
            DiscoveryServiceGrpc.DiscoveryServiceStub asyncStub = DiscoveryServiceGrpc.newStub(channel);
            StreamObserver<ClientFrame> requests = asyncStub.openSession(new StreamObserver<ServerFrame>() {
                @Override
                public void onNext(ServerFrame value) {
                    inbound.offer(value);
                }

                @Override
                public void onError(Throwable t) {
                    inbound.offer(t);
                    completed.countDown();
                }

                @Override
                public void onCompleted() {
                    completed.countDown();
                }
            });
            requests.onNext(ClientFrame.newBuilder()
                    .setHello(Hello.newBuilder().setProtocolVersion(1).setClientId("e2e-client"))
                    .build());
            ServerFrame helloFrame = awaitFrame(inbound);
            assertThat(helloFrame.getPayloadCase()).isEqualTo(ServerFrame.PayloadCase.HELLO_ACK);
            HelloAck helloAck = helloFrame.getHelloAck();
            assertThat(helloAck.getSessionId()).isNotEmpty();
            assertThat(helloAck.getResumeToken()).isNotEmpty();
            assertThat(helloAck.getResumed()).isFalse();
            assertThat(helloAck.getCode()).isEqualTo(ErrorCode.OK);
            assertThat(helloAck.getHeartbeatIntervalMs()).isEqualTo(5_000);
            assertThat(helloAck.getTtlMs()).isEqualTo(15_000);
            assertThat(helloAck.getGraceMs()).isEqualTo(3_000);
            assertThat(helloAck.getPushMode()).isEqualTo(PushMode.SNAPSHOT_ONLY);
            assertThat(helloAck.getMaxRegisterBatch()).isEqualTo(1_000);

            // 2. Register：注册一个临时实例，回执 accepted=true。
            ServiceKey protoService = ServiceKey.newBuilder().setGroup("default")
                    .setNamespace("default").setServiceName("orders").build();
            com.meepio.middleware.weaver.proto.InstanceRegistration protoRegistration =
                    com.meepio.middleware.weaver.proto.InstanceRegistration.newBuilder()
                            .setServiceKey(protoService)
                            .setHost("10.0.0.1")
                            .setPort(8080)
                            .setCluster("default")
                            .setProtocol("http")
                            .setZone("zone-a")
                            .setRegion("region-a")
                            .setVersion("1.0.0")
                            .build();
            requests.onNext(ClientFrame.newBuilder()
                    .setRegisterReq(Register.newBuilder()
                            .setRequestId("req-1")
                            .addInstances(protoRegistration))
                    .build());
            ServerFrame registerFrame = awaitFrame(inbound);
            assertThat(registerFrame.getPayloadCase()).isEqualTo(ServerFrame.PayloadCase.REGISTER_ACK);
            RegisterAck registerAck = registerFrame.getRegisterAck();
            assertThat(registerAck.getResultsCount()).isEqualTo(1);
            assertThat(registerAck.getResults(0).getAccepted()).isTrue();
            assertThat(registerAck.getResults(0).getCode()).isEqualTo(ErrorCode.OK);

            // 3. FetchServiceSnapshot：完整快照分片返回，apRev 应为 1。
            DiscoveryServiceGrpc.DiscoveryServiceBlockingStub blocking = DiscoveryServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(AWAIT_SECONDS, TimeUnit.SECONDS);
            Iterator<ServiceSnapshotChunk> chunks = blocking.fetchServiceSnapshot(
                    FetchServiceSnapshotRequest.newBuilder()
                            .setServiceKey(protoService)
                            .setProtocolVersion(1)
                            .build());
            assertThat(chunks.hasNext()).isTrue();
            ServiceSnapshotChunk chunk = chunks.next();
            assertThat(chunk.getChunkCount()).isEqualTo(1);
            assertThat(chunk.getApRev()).isEqualTo(1L);
            assertThat(chunk.getPayload().isEmpty()).isFalse();
            assertThat(chunks.hasNext()).isFalse();

            // 4. Subscribe：首帧必须是完整快照基线（M1 固定快照模式，needSnapshot=false）。
            Iterator<ServicePush> pushes = blocking.subscribe(SubscribeRequest.newBuilder()
                    .setServiceKey(protoService)
                    .setProtocolVersion(1)
                    .build());
            assertThat(pushes.hasNext()).isTrue();
            ServicePush baseline = pushes.next();
            assertThat(baseline.getPushType()).isEqualTo(PushType.SNAPSHOT);
            assertThat(baseline.getNeedSnapshot()).isFalse();
            assertThat(baseline.getApRev()).isEqualTo(1L);

            // 5. Heartbeat：纯续租，回执不应报缺失实例。
            requests.onNext(ClientFrame.newBuilder()
                    .setHeartbeatReq(Heartbeat.newBuilder()
                            .setRequestId("hb-1")
                            .addInstanceKeys(com.meepio.middleware.weaver.proto.InstanceKey.newBuilder()
                                    .setServiceKey(protoService).setHost("10.0.0.1").setPort(8080)))
                    .build());
            ServerFrame heartbeatFrame = awaitFrame(inbound);
            assertThat(heartbeatFrame.getPayloadCase()).isEqualTo(ServerFrame.PayloadCase.HEARTBEAT_ACK);
            HeartbeatAck heartbeatAck = heartbeatFrame.getHeartbeatAck();
            assertThat(heartbeatAck.getMissingInstanceKeysCount()).isZero();

            // 6. Close：显式关闭立即删除并生成 CLIENT_CLOSE 墓碑，随后服务端结束流。
            requests.onNext(ClientFrame.newBuilder().setClose(Close.getDefaultInstance()).build());
            assertThat(completed.await(AWAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            InstanceKey domainKey = InstanceKey.of(
                    com.meepio.middleware.weaver.ap.model.instance.ServiceKey.of("default", "default", "orders"),
                    "10.0.0.1", 8080);
            InstanceRecord record = server.engine().record(domainKey);
            assertThat(record).isNotNull();
            assertThat(record.deleted()).isTrue();
        } finally {
            if (channel != null) {
                channel.shutdownNow();
            }
            server.stop();
        }
    }

    /** 从入站队列等待下一帧；收到异常直接抛出，超时失败避免测试挂起。 */
    private static ServerFrame awaitFrame(BlockingQueue<Object> inbound) throws Exception {
        Object item = inbound.poll(AWAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(item).as("timed out waiting for server frame").isNotNull();
        if (item instanceof Throwable) {
            throw new AssertionError("stream terminated with error", (Throwable) item);
        }
        return (ServerFrame) item;
    }
}
