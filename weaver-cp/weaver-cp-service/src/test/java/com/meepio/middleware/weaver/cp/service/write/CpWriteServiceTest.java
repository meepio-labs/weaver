package com.meepio.middleware.weaver.cp.service.write;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.support.FakeCpRaftNode;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link CpWriteService} 校验、摘要、命令组装与错误传播测试。 */
class CpWriteServiceTest {
    /** 测试用固定时钟。 */
    private ManualClock clock;
    /** 测试用 Raft 节点桩。 */
    private FakeCpRaftNode node;
    /** 被测服务。 */
    private CpWriteService service;
    /** 规范化命名空间写载荷。 */
    private byte[] canonicalPayload;

    @BeforeEach
    void setUp() {
        clock = new ManualClock(1_000_000L);
        node = new FakeCpRaftNode();
        service = new CpWriteService(node, clock);
        canonicalPayload = CpWritePayloadCodec.encode(NamespaceWrite.of("prod", "production", true));
    }

    @Test
    void submitsCanonicalCommandAndMapsApplyResult() {
        final CpWriteResult expected = CpWriteResult.ok("created", new byte[] {1, 2}, 9L, "rv-9");
        node.proposeHandler = command -> CpApplyResult.of(expected, Collections.emptySet(), true);
        String expectedHash = CpRequestHash.compute(CpOperation.PUT_NAMESPACE, canonicalPayload);

        CpWriteOutcome outcome = service.write(CpWriteInput.of("PUT_NAMESPACE", canonicalPayload,
                "idem-1", expectedHash, "alice"));

        assertThat(node.proposeCount).isEqualTo(1);
        CpCommand command = node.lastCommand;
        assertThat(command.operation()).isEqualTo(CpOperation.PUT_NAMESPACE);
        assertThat(command.principal()).isEqualTo("alice");
        assertThat(command.idempotencyKey()).isEqualTo("idem-1");
        assertThat(command.requestHash()).isEqualTo(expectedHash);
        assertThat(command.proposedAtMs()).isEqualTo(1_000_000L);
        assertThat(command.payload()).isEqualTo(canonicalPayload);
        assertThat(outcome.result()).isEqualTo(expected);
        assertThat(outcome.replayed()).isTrue();
    }

    @Test
    void defaultsPrincipalWhenEmptyAndAcceptsMissingRequestHash() {
        node.proposeHandler = command -> CpApplyResult.of(
                CpWriteResult.ok(new byte[0], 1L, "rv-1"), Collections.emptySet(), false);

        service.write(CpWriteInput.of("PUT_NAMESPACE", canonicalPayload, null, null, null));

        assertThat(node.lastCommand.principal()).isEqualTo(CpWriteService.DEFAULT_PRINCIPAL);
        assertThat(node.lastCommand.idempotencyKey()).isEmpty();
    }

    @Test
    void rejectsUnknownOperationWrongPayloadAndHashMismatch() {
        assertInvalid(CpWriteInput.of("NOT_AN_OPERATION", canonicalPayload, "", "", ""));
        assertInvalid(CpWriteInput.of("PUT_NAMESPACE", new byte[] {9, 9, 9}, "", "", ""));
        assertInvalid(CpWriteInput.of("PUT_NAMESPACE", canonicalPayload, "", "deadbeef", ""));
        assertThat(node.proposeCount).isZero();
    }

    @Test
    void rejectsNonCanonicalPayload() {
        byte[] nonCanonical = new byte[canonicalPayload.length + 1];
        System.arraycopy(canonicalPayload, 0, nonCanonical, 0, canonicalPayload.length);
        // 追加一个尾随字节：无论解码器拒绝还是忽略尾随字节，都必须以 INVALID_ARGUMENT 拒绝。
        nonCanonical[canonicalPayload.length] = 0;
        assertInvalid(CpWriteInput.of("PUT_NAMESPACE", nonCanonical, "", "", ""));
        assertThat(node.proposeCount).isZero();
    }

    @Test
    void propagatesConsensusFailureWithoutRewrapping() {
        RegistryException failure = new RegistryException(ErrorCode.NOT_LEADER, "not leader");
        node.proposeFailure = failure;

        assertThatThrownBy(() -> service.write(CpWriteInput.of("PUT_NAMESPACE", canonicalPayload,
                "", "", ""))).isSameAs(failure);
    }

    private void assertInvalid(CpWriteInput input) {
        assertThatThrownBy(() -> service.write(input))
                .isInstanceOf(RegistryException.class)
                .satisfies(e -> assertThat(((RegistryException) e).code())
                        .isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
}
