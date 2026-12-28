package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CpAdminPortAdapter} 单测：验证管理端口到 CP 控制面服务的映射、编码、幂等参数透传、
 * 一致性等级解析、异常透传与内部契约破坏映射。
 */
class CpAdminPortAdapterTest {

    /** 可控的 CP 控制面服务替身：记录最近一次入参并返回预置结果或抛出预置异常。 */
    private static final class FakeCpControlService implements CpControlService {
        /** 最近一次写请求入参。 */
        CpWriteInput lastWrite;
        /** 最近一次读请求入参。 */
        CpReadInput lastRead;
        /** 写调用次数。 */
        int writeCalls;
        /** 读调用次数。 */
        int readCalls;
        /** 预置写结果（可为 null 以模拟内部契约破坏）。 */
        CpWriteOutcome writeOutcome;
        /** 预置读结果（可为 null 以模拟内部契约破坏）。 */
        CpReadOutcome readOutcome;
        /** 预置写异常（非 null 时抛出）。 */
        RegistryException writeFailure;
        /** 预置读异常（非 null 时抛出）。 */
        RegistryException readFailure;

        @Override
        public CpWriteOutcome write(CpWriteInput input) {
            writeCalls++;
            lastWrite = input;
            if (writeFailure != null) {
                throw writeFailure;
            }
            return writeOutcome;
        }

        @Override
        public CpReadOutcome read(CpReadInput input) {
            readCalls++;
            lastRead = input;
            if (readFailure != null) {
                throw readFailure;
            }
            return readOutcome;
        }

        @Override
        public ListServicesPage listServices(ListServicesQuery query) {
            throw new UnsupportedOperationException("admin CP adapter tests do not use service catalog");
        }
    }

    /** 创建写请求：默认 PUT_NAMESPACE + 合法 payload。 */
    private static CpAdminWriteRequest namespaceWriteRequest() {
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("namespace", "prod");
        payload.put("description", "production");
        return new CpAdminWriteRequest("PUT_NAMESPACE", payload, "idem-1", "", "admin-1");
    }

    /** 断言异常是带指定权威错误码的 RegistryException。 */
    private static void assertRegistryError(Throwable throwable, ErrorCode expected) {
        assertThat(throwable).isInstanceOf(RegistryException.class);
        assertThat(((RegistryException) throwable).code()).isEqualTo(expected);
    }

    // ------------------------------------------------------------------
    // 写路径
    // ------------------------------------------------------------------

    /** 写路径应映射载荷、规范编码、透传幂等参数，并完整转换业务结果（含 replayed）。 */
    @Test
    void writeEncodesCanonicalPayloadAndMapsResult() {
        FakeCpControlService control = new FakeCpControlService();
        control.writeOutcome = CpWriteOutcome.of(
                CpWriteResult.ok("created", new byte[]{1, 2}, 42L, "rv-1"), true);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        CpAdminWriteResult result = adapter.write(namespaceWriteRequest());

        assertThat(control.writeCalls).isEqualTo(1);
        CpWriteInput input = control.lastWrite;
        assertThat(input.operation()).isEqualTo("PUT_NAMESPACE");
        assertThat(input.payload()).isEqualTo(CpWritePayloadCodec.encode(
                NamespaceWrite.of("prod", "production", true)));
        assertThat(input.idempotencyKey()).isEqualTo("idem-1");
        assertThat(input.requestHash()).isEmpty();
        assertThat(input.principal()).isEqualTo("admin-1");

        assertThat(result.code()).isEqualTo(ErrorCode.OK);
        assertThat(result.message()).isEqualTo("created");
        assertThat(result.payload()).containsExactly(1, 2);
        assertThat(result.cpRev()).isEqualTo(42L);
        assertThat(result.resourceVersion()).isEqualTo("rv-1");
        assertThat(result.replayed()).isTrue();
        assertThat(result.success()).isTrue();
    }

    /** 客户端声明的 requestHash 必须原样提交给 CP 服务校验，不得在适配层自行覆盖。 */
    @Test
    void writePreservesDeclaredRequestHash() {
        FakeCpControlService control = new FakeCpControlService();
        control.writeOutcome = CpWriteOutcome.of(CpWriteResult.ok(new byte[0], 7L, "rv-7"), false);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("namespace", "prod");
        CpAdminWriteRequest request = new CpAdminWriteRequest("PUT_NAMESPACE", payload,
                "", "declared-hash", "operator-2");

        adapter.write(request);

        assertThat(control.lastWrite.requestHash()).isEqualTo("declared-hash");
        assertThat(control.lastWrite.idempotencyKey()).isEmpty();
        assertThat(control.lastWrite.principal()).isEqualTo("operator-2");
    }

    /** 业务失败结果应原样透传错误码与消息，不转换为异常。 */
    @Test
    void writePropagatesBusinessFailureResult() {
        FakeCpControlService control = new FakeCpControlService();
        control.writeOutcome = CpWriteOutcome.of(
                CpWriteResult.failure(ErrorCode.IDEMPOTENCY_CONFLICT, "hash mismatch"), false);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        CpAdminWriteResult result = adapter.write(namespaceWriteRequest());

        assertThat(result.code()).isEqualTo(ErrorCode.IDEMPOTENCY_CONFLICT);
        assertThat(result.message()).isEqualTo("hash mismatch");
        assertThat(result.success()).isFalse();
        assertThat(result.cpRev()).isZero();
        assertThat(result.resourceVersion()).isEmpty();
        assertThat(result.replayed()).isFalse();
    }

    /** 共识/传输层 RegistryException 必须原样抛出（含 retryAfterMs），供 HTTP 层映射。 */
    @Test
    void writePropagatesControlServiceRegistryException() {
        FakeCpControlService control = new FakeCpControlService();
        RegistryException failure = new RegistryException(ErrorInfo.of(ErrorCode.NOT_LEADER, "leader moved", 1500L));
        control.writeFailure = failure;
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.write(namespaceWriteRequest())).isSameAs(failure);
        assertThat(failure.error().retryAfterMs()).isEqualTo(1500L);
    }

    /** 未知操作名必须在适配层被拒绝，且不调用 CP 服务。 */
    @Test
    void writeRejectsUnknownOperationWithoutCallingControlService() {
        FakeCpControlService control = new FakeCpControlService();
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);
        CpAdminWriteRequest request = new CpAdminWriteRequest("DROP_EVERYTHING",
                Collections.<String, Object>emptyMap(), "", "", "admin-1");

        assertThatThrownBy(() -> adapter.write(request)).satisfies(error ->
                assertRegistryError(error, ErrorCode.INVALID_ARGUMENT));
        assertThat(control.writeCalls).isZero();
    }

    /** 载荷非法必须在适配层被拒绝，且不调用 CP 服务。 */
    @Test
    void writeRejectsInvalidPayloadWithoutCallingControlService() {
        FakeCpControlService control = new FakeCpControlService();
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);
        CpAdminWriteRequest request = new CpAdminWriteRequest("PUT_NAMESPACE",
                Collections.<String, Object>emptyMap(), "", "", "admin-1");

        assertThatThrownBy(() -> adapter.write(request)).satisfies(error ->
                assertRegistryError(error, ErrorCode.INVALID_ARGUMENT));
        assertThat(control.writeCalls).isZero();
    }

    /** CP 服务返回 null outcome 属于内部契约破坏，映射 INTERNAL。 */
    @Test
    void writeMapsNullOutcomeToInternal() {
        FakeCpControlService control = new FakeCpControlService();
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.write(namespaceWriteRequest())).satisfies(error ->
                assertRegistryError(error, ErrorCode.INTERNAL));
    }

    /** CP 写结果出现负 cpRev 说明内部契约破坏，映射 INTERNAL 而非参数错误。 */
    @Test
    void writeMapsNegativeCpRevToInternal() {
        FakeCpControlService control = new FakeCpControlService();
        control.writeOutcome = CpWriteOutcome.of(
                CpWriteResult.restore(ErrorCode.OK, "", new byte[0], -1L, ""), false);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.write(namespaceWriteRequest())).satisfies(error ->
                assertRegistryError(error, ErrorCode.INTERNAL));
    }

    // ------------------------------------------------------------------
    // 读路径
    // ------------------------------------------------------------------

    /** 显式一致性等级按领域枚举精确解析并传给 CP 读服务，结果反映实际生效等级。 */
    @Test
    void readParsesExplicitConsistencyAndMapsOutcome() {
        FakeCpControlService control = new FakeCpControlService();
        control.readOutcome = CpReadOutcome.of(new byte[]{9}, 88L, ConsistencyLevel.LEASE_READ);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        CpAdminReadResult result = adapter.read(new CpAdminReadRequest("service/prod/orders/default", "LEASE_READ"));

        assertThat(control.readCalls).isEqualTo(1);
        assertThat(control.lastRead.query()).isEqualTo("service/prod/orders/default");
        assertThat(control.lastRead.consistency()).isEqualTo(ConsistencyLevel.LEASE_READ);
        assertThat(result.payload()).containsExactly(9);
        assertThat(result.cpRev()).isEqualTo(88L);
        assertThat(result.servedConsistency()).isEqualTo("LEASE_READ");
    }

    /** 空一致性等级交给 CP 层按默认 READ_INDEX 处理；返回的实际生效等级可能因降级而不同。 */
    @Test
    void readEmptyConsistencyPassesNullAndReportsServedConsistency() {
        FakeCpControlService control = new FakeCpControlService();
        control.readOutcome = CpReadOutcome.of(new byte[0], 9L, ConsistencyLevel.LOCAL_CACHE_READ);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        CpAdminReadResult result = adapter.read(new CpAdminReadRequest("service/prod/orders/default", "  "));

        assertThat(control.lastRead.consistency()).isNull();
        assertThat(result.servedConsistency()).isEqualTo("LOCAL_CACHE_READ");
    }

    /** 不受支持的一致性等级必须拒绝，且不调用 CP 服务（区分大小写、不接受缩写）。 */
    @Test
    void readRejectsUnsupportedConsistencyWithoutCallingControlService() {
        FakeCpControlService control = new FakeCpControlService();
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.read(new CpAdminReadRequest("service/prod/orders/default", "lease")))
                .satisfies(error -> assertRegistryError(error, ErrorCode.INVALID_ARGUMENT));
        assertThat(control.readCalls).isZero();
    }

    /** CP 读服务抛出的 RegistryException 必须原样透传。 */
    @Test
    void readPropagatesControlServiceRegistryException() {
        FakeCpControlService control = new FakeCpControlService();
        RegistryException failure = new RegistryException(ErrorInfo.of(ErrorCode.TIMEOUT, "read index timeout", 250L));
        control.readFailure = failure;
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.read(new CpAdminReadRequest("service/prod/orders/default", "READ_INDEX")))
                .isSameAs(failure);
    }

    /** CP 读服务返回 null outcome 映射 INTERNAL。 */
    @Test
    void readMapsNullOutcomeToInternal() {
        FakeCpControlService control = new FakeCpControlService();
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.read(new CpAdminReadRequest("service/prod/orders/default", "")))
                .satisfies(error -> assertRegistryError(error, ErrorCode.INTERNAL));
    }

    /** CP 读服务返回负 cpRev 映射 INTERNAL。 */
    @Test
    void readMapsNegativeCpRevToInternal() {
        FakeCpControlService control = new FakeCpControlService();
        control.readOutcome = CpReadOutcome.of(new byte[0], -5L, ConsistencyLevel.READ_INDEX);
        CpAdminPortAdapter adapter = new CpAdminPortAdapter(control);

        assertThatThrownBy(() -> adapter.read(new CpAdminReadRequest("service/prod/orders/default", "")))
                .satisfies(error -> assertRegistryError(error, ErrorCode.INTERNAL));
    }
}
