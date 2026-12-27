package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.proto.ConsistencyMode;
import com.meepio.middleware.weaver.proto.CpReadRequest;
import com.meepio.middleware.weaver.proto.CpReadResponse;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.CpWriteResponse;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.ErrorCode;
import com.meepio.middleware.weaver.proto.ListServicesRequest;
import com.meepio.middleware.weaver.proto.ListServicesResponse;
import com.meepio.middleware.weaver.server.cp.CpRuntime;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DiscoveryNodeServer} CP 端到端集成测试：通过 in-process gRPC 启动真实服务端装配，
 * 验证 CP Raft 选主、CpWrite 落库与投影缓存更新、幂等重放、CpRead 强一致读及服务目录查询。
 *
 * <p>测试关注服务端组合根的正确装配：gRPC 控制面 RPC 必须真实路由到 JRaft 状态机，
 * 且写入结果必须同步反映到注入推送链路的 {@code CpProjectionCache}。</p>
 */
class DiscoveryNodeServerCpTest {
    /** 单个用例独立的 Raft 数据目录，避免日志互相污染。 */
    @TempDir
    Path tempDir;

    /** 申请一个本地空闲端口用于 CP Raft RPC（与 gRPC 端口分离）。 */
    private static int freePort() throws IOException {
        ServerSocket socket = new ServerSocket(0);
        try {
            return socket.getLocalPort();
        } finally {
            socket.close();
        }
    }

    /** 轮询等待单节点 CP Raft 完成选主，超时直接失败。 */
    private static void awaitLeader(CpRuntime runtime, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (runtime.raftNode().isLeader()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("CP raft node did not become leader within " + timeoutMs + " ms");
    }

    /** 验证：启用 CP 的服务端经 gRPC 完成写、幂等重放、强一致读与服务目录查询。 */
    @Test
    void servesCpControlPlaneEndToEnd() throws Exception {
        ManualClock clock = new ManualClock(3_000_000L);
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-cp-e2e")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .cpEnabled(true)
                .cpDataDir(tempDir.resolve("cp-raft").toString())
                .cpGroupId("weaver-cp-e2e-" + UUID.randomUUID())
                .cpPeerId("127.0.0.1:" + freePort())
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, clock);
        ManagedChannel channel = null;
        try {
            String serverName = InProcessServerBuilder.generateName();
            server.startOn(InProcessServerBuilder.forName(serverName).directExecutor());
            channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
            assertThat(server.cpRuntime()).isNotNull();
            awaitLeader(server.cpRuntime(), 15_000L);

            DiscoveryServiceGrpc.DiscoveryServiceBlockingStub stub =
                    DiscoveryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);

            // 1. CpWrite：通过 gRPC 提交规范命名空间写入，应成功并返回递增后的 cpRev。
            byte[] payload = CpWritePayloadCodec.encode(NamespaceWrite.of("prod", "production", true));
            CpWriteRequest writeRequest = CpWriteRequest.newBuilder()
                    .setOperation("PUT_NAMESPACE")
                    .setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                    .setIdempotencyKey("idem-e2e-1")
                    .setProtocolVersion(1)
                    .build();
            CpWriteResponse writeResponse = stub.cpWrite(writeRequest);
            assertThat(writeResponse.getCode()).isEqualTo(ErrorCode.OK);
            assertThat(writeResponse.getCpRev()).isGreaterThan(0L);
            // 投影缓存必须随状态机 apply 同步更新，推送链路才能看到最新 CP 状态。
            assertThat(server.cpRuntime().projectionCache().state().namespaces()).containsKey("prod");
            // 写入结果的 cpRev 是该命令所在日志索引；JRaft 可能在其后 apply 配置变更/空推进，
            // 因此投影缓存当前 appliedIndex 允许大于该次写回的 cpRev，但不能落后。
            assertThat(server.cpRuntime().projectionCache().appliedIndex())
                    .isGreaterThanOrEqualTo(writeResponse.getCpRev());

            // 2. 幂等重放：同 key + 同规范载荷应返回完全一致的 cpRev，不重复推进状态。
            long appliedAfterFirstWrite = server.cpRuntime().projectionCache().appliedIndex();
            CpWriteResponse replay = stub.cpWrite(writeRequest);
            assertThat(replay.getCode()).isEqualTo(ErrorCode.OK);
            assertThat(replay.getCpRev()).isEqualTo(writeResponse.getCpRev());
            assertThat(server.cpRuntime().projectionCache().appliedIndex())
                    .isGreaterThanOrEqualTo(appliedAfterFirstWrite);

            // 3. CpRead：默认强一致读（ReadIndex），校验命名空间查询与生效读模式。
            CpReadResponse readResponse = stub.cpRead(CpReadRequest.newBuilder()
                    .setQuery("namespace/prod")
                    .setConsistency(ConsistencyMode.READ_INDEX)
                    .setProtocolVersion(1)
                    .build());
            assertThat(readResponse.getCode()).isEqualTo(ErrorCode.OK);
            assertThat(readResponse.getCpRev()).isGreaterThanOrEqualTo(writeResponse.getCpRev());
            assertThat(readResponse.getServedConsistency()).isEqualTo(ConsistencyMode.READ_INDEX);
            assertThat(readResponse.getPayload().size()).isGreaterThan(0);

            // 4. ListServices：服务目录可正常分页返回（当前无 AP 实例，至少不报错）。
            ListServicesResponse listResponse = stub.listServices(ListServicesRequest.newBuilder()
                    .setNamespace("prod")
                    .setPageSize(10)
                    .build());
            assertThat(listResponse.getServicesList()).isEmpty();
            assertThat(listResponse.getNextPageToken()).isEmpty();
        } finally {
            if (channel != null) {
                channel.shutdownNow();
            }
            server.stop();
        }
    }
}
