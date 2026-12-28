package com.meepio.middleware.weaver.server.grpc.service;

import com.google.protobuf.ByteString;
import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceListEntry;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceRef;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.proto.ConsistencyMode;
import com.meepio.middleware.weaver.proto.CpReadRequest;
import com.meepio.middleware.weaver.proto.CpReadResponse;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.CpWriteResponse;
import com.meepio.middleware.weaver.proto.ListServicesRequest;
import com.meepio.middleware.weaver.proto.ListServicesResponse;
import com.meepio.middleware.weaver.server.grpc.support.RecordingObserver;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * M2 CP 控制面 gRPC 方法单测：覆盖 CpWrite / CpRead / ListServices 的字段映射、
 * 业务失败通过响应体表达、传输失败映射为可重试 gRPC 状态、协议版本校验与 CP 未启用时的降级行为。
 */
class DiscoveryServiceImplCpTest {
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置（默认协议版本）。 */
    private final RegistryConfig config = RegistryConfig.builder().build();
    /** 被测 AP 引擎（仅用于满足服务构造依赖）。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, config, clock, null);
    /** 订阅注册表。 */
    private final SubscriptionRegistry subscriptions = new SubscriptionRegistry();
    /** 推送分发引擎。 */
    private final PushDispatcher dispatcher = new PushDispatcher(engine, subscriptions, clock, config);
    /** 同步执行器。 */
    private final Executor directExecutor = new Executor() {
        @Override
        public void execute(Runnable command) {
            command.run();
        }
    };
    /** 可编程 CP 控制面测试桩。 */
    private final FakeCpControlService cp = new FakeCpControlService();
    /** 启用 CP 的上线态服务实现。 */
    private final DiscoveryServiceImpl service =
            new DiscoveryServiceImpl(engine, config, subscriptions, dispatcher, directExecutor, cp);
    /** 未启用 CP 的服务实现（验证 UNSUPPORTED 降级）。 */
    private final DiscoveryServiceImpl cpDisabledService =
            new DiscoveryServiceImpl(engine, config, subscriptions, dispatcher, directExecutor);

    /** 验证：CpWrite 完整透传请求字段，并把状态机结果映射回响应体。 */
    @Test
    void cpWriteMapsRequestAndResponse() {
        cp.writeOutcome = CpWriteOutcome.of(
                CpWriteResult.ok("created", new byte[]{9, 8}, 12L, "rv-12"), true);

        RecordingObserver<CpWriteResponse> out = new RecordingObserver<CpWriteResponse>();
        service.cpWrite(CpWriteRequest.newBuilder()
                .setOperation("REGISTER_PERSISTENT")
                .setPayload(ByteString.copyFrom(new byte[]{1, 2, 3}))
                .setIdempotencyKey("idem-1")
                .setRequestHash("hash-1")
                .setProtocolVersion(1)
                .build(), out);

        assertThat(out.error).isNull();
        assertThat(out.completed).isTrue();
        assertThat(out.values).hasSize(1);
        CpWriteResponse response = out.values.get(0);
        assertThat(response.getCode()).isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.OK);
        assertThat(response.getPayload().toByteArray()).isEqualTo(new byte[]{9, 8});
        assertThat(response.getCpRev()).isEqualTo(12L);
        assertThat(response.getResourceVersion()).isEqualTo("rv-12");

        assertThat(cp.lastWrite.operation()).isEqualTo("REGISTER_PERSISTENT");
        assertThat(cp.lastWrite.payload()).isEqualTo(new byte[]{1, 2, 3});
        assertThat(cp.lastWrite.idempotencyKey()).isEqualTo("idem-1");
        assertThat(cp.lastWrite.requestHash()).isEqualTo("hash-1");
    }

    /** 验证：业务失败（如幂等冲突）通过响应体错误码表达，而非 gRPC 错误。 */
    @Test
    void cpWriteReturnsBusinessFailureInResponseBody() {
        cp.writeOutcome = CpWriteOutcome.of(
                CpWriteResult.failure(ErrorCode.IDEMPOTENCY_CONFLICT, "hash mismatch"), false);

        RecordingObserver<CpWriteResponse> out = new RecordingObserver<CpWriteResponse>();
        service.cpWrite(CpWriteRequest.newBuilder().setProtocolVersion(1).build(), out);

        assertThat(out.error).isNull();
        assertThat(out.completed).isTrue();
        assertThat(out.values).hasSize(1);
        assertThat(out.values.get(0).getCode())
                .isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.IDEMPOTENCY_CONFLICT);
        assertThat(out.values.get(0).getMessage()).isEqualTo("hash mismatch");
    }

    /** 验证：共识层失败（非 Leader）映射为统一 gRPC 状态，不落入内部错误。 */
    @Test
    void cpWriteMapsTransportFailureToGrpcStatus() {
        cp.writeFailure = new RegistryException(ErrorCode.NOT_LEADER, "leader changed");

        RecordingObserver<CpWriteResponse> out = new RecordingObserver<CpWriteResponse>();
        service.cpWrite(CpWriteRequest.newBuilder().setProtocolVersion(1).build(), out);

        assertThat(out.error).isNotNull();
        assertThat(Status.fromThrowable(out.error).getCode()).isEqualTo(Status.Code.ABORTED);
        assertThat(Status.fromThrowable(out.error).getDescription()).isEqualTo("leader changed");
    }

    /** 验证：CpRead 正确映射请求一致性模式，并回填服务端实际生效的读模式与 CP 版本。 */
    @Test
    void cpReadMapsConsistencyAndServedMode() {
        cp.readOutcome = CpReadOutcome.of(new byte[]{4, 5}, 33L, ConsistencyLevel.READ_INDEX);

        RecordingObserver<CpReadResponse> out = new RecordingObserver<CpReadResponse>();
        service.cpRead(CpReadRequest.newBuilder()
                .setQuery("service/prod/orders/default")
                .setConsistency(ConsistencyMode.LOCAL_CACHE)
                .setProtocolVersion(1)
                .build(), out);

        assertThat(out.error).isNull();
        assertThat(out.completed).isTrue();
        CpReadResponse response = out.values.get(0);
        assertThat(response.getCode()).isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.OK);
        assertThat(response.getPayload().toByteArray()).isEqualTo(new byte[]{4, 5});
        assertThat(response.getCpRev()).isEqualTo(33L);
        assertThat(response.getServedConsistency()).isEqualTo(ConsistencyMode.READ_INDEX);

        assertThat(cp.lastRead.query()).isEqualTo("service/prod/orders/default");
        assertThat(cp.lastRead.consistency()).isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);
    }

    /** 验证：ListServices 映射分页结果与服务摘要，并透传下一页令牌。 */
    @Test
    void listServicesMapsEntriesAndNextToken() {
        cp.listServicesPage = ListServicesPage.of(Arrays.asList(
                ServiceListEntry.of(ServiceRef.of("prod", "default", "orders"), 5L, 0L),
                ServiceListEntry.of(ServiceRef.of("prod", "default", "pay"), 0L, 21L)), "next-token");

        RecordingObserver<ListServicesResponse> out = new RecordingObserver<ListServicesResponse>();
        service.listServices(ListServicesRequest.newBuilder()
                .setNamespace("prod")
                .setPrefix("or")
                .setPageSize(2)
                .setPageToken("token-0")
                .build(), out);

        assertThat(out.error).isNull();
        assertThat(out.completed).isTrue();
        ListServicesResponse response = out.values.get(0);
        assertThat(response.getNextPageToken()).isEqualTo("next-token");
        assertThat(response.getServicesList()).hasSize(2);
        assertThat(response.getServices(0).getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(response.getServices(0).getApRev()).isEqualTo(5L);
        assertThat(response.getServices(0).getCpRev()).isEqualTo(0L);
        assertThat(response.getServices(1).getServiceKey().getGroup()).isEqualTo("default");
        assertThat(response.getServices(1).getCpRev()).isEqualTo(21L);

        assertThat(cp.lastListQuery.namespace()).isEqualTo("prod");
        assertThat(cp.lastListQuery.prefix()).isEqualTo("or");
        assertThat(cp.lastListQuery.pageSize()).isEqualTo(2);
        assertThat(cp.lastListQuery.pageToken()).isEqualTo("token-0");
    }

    /** 验证：协议版本高于服务端版本时统一返回 UNSUPPORTED_VERSION（gRPC UNIMPLEMENTED）。 */
    @Test
    void cpMethodsRejectUnsupportedProtocolVersion() {
        RecordingObserver<CpWriteResponse> writeOut = new RecordingObserver<CpWriteResponse>();
        service.cpWrite(CpWriteRequest.newBuilder().setProtocolVersion(99).build(), writeOut);
        assertThat(Status.fromThrowable(writeOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);

        RecordingObserver<CpReadResponse> readOut = new RecordingObserver<CpReadResponse>();
        service.cpRead(CpReadRequest.newBuilder().setProtocolVersion(99).build(), readOut);
        assertThat(Status.fromThrowable(readOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);
    }

    /** 验证：未注入 CpControlService 时三个 CP 方法统一返回 UNSUPPORTED（gRPC UNIMPLEMENTED）。 */
    @Test
    void cpDisabledReturnsUnsupported() {
        RecordingObserver<CpWriteResponse> writeOut = new RecordingObserver<CpWriteResponse>();
        cpDisabledService.cpWrite(CpWriteRequest.newBuilder().setProtocolVersion(1).build(), writeOut);
        assertThat(Status.fromThrowable(writeOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);

        RecordingObserver<CpReadResponse> readOut = new RecordingObserver<CpReadResponse>();
        cpDisabledService.cpRead(CpReadRequest.newBuilder().setProtocolVersion(1).build(), readOut);
        assertThat(Status.fromThrowable(readOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);

        RecordingObserver<ListServicesResponse> listOut = new RecordingObserver<ListServicesResponse>();
        cpDisabledService.listServices(ListServicesRequest.getDefaultInstance(), listOut);
        assertThat(Status.fromThrowable(listOut.error).getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);
    }

    /** 可编程 CP 控制面桩：记录最近一次入参并返回预设结果或抛出预设异常。 */
    private static final class FakeCpControlService implements CpControlService {
        /** 最近一次写入入参。 */
        private CpWriteInput lastWrite;
        /** 最近一次读取入参。 */
        private CpReadInput lastRead;
        /** 最近一次目录查询条件。 */
        private ListServicesQuery lastListQuery;
        /** 写结果；未设置时返回一个默认成功结果。 */
        private CpWriteOutcome writeOutcome = CpWriteOutcome.of(CpWriteResult.ok(new byte[0], 1L, ""), false);
        /** 写异常；非空时优先抛出。 */
        private RuntimeException writeFailure;
        /** 读结果；未设置时返回空载荷默认结果。 */
        private CpReadOutcome readOutcome = CpReadOutcome.of(new byte[0], 0L, ConsistencyLevel.READ_INDEX);
        /** 目录结果；未设置时返回空页。 */
        private ListServicesPage listServicesPage = ListServicesPage.of(
                Collections.<ServiceListEntry>emptyList(), "");

        @Override
        public CpWriteOutcome write(CpWriteInput input) {
            this.lastWrite = input;
            if (writeFailure != null) {
                throw writeFailure;
            }
            return writeOutcome;
        }

        @Override
        public CpReadOutcome read(CpReadInput input) {
            this.lastRead = input;
            return readOutcome;
        }

        @Override
        public ListServicesPage listServices(ListServicesQuery query) {
            this.lastListQuery = query;
            return listServicesPage;
        }
    }
}
