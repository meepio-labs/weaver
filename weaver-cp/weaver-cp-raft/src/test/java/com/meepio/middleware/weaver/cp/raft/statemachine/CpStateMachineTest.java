package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CP 状态机单测：覆盖幂等重复返回首次完整结果、同 key 不同内容冲突、快照恢复后幂等仍有效、
 * 基于日志 proposedAtMs 的确定性 GC（多副本一致）、超限守卫与受影响服务精确计算。
 */
class CpStateMachineTest {
    /** 测试命名空间。 */
    private static final String NAMESPACE = "ns";
    /** 测试服务 A。 */
    private static final CpServiceKey SERVICE_A = CpServiceKey.of(NAMESPACE, "default", "service-a");
    /** 测试服务 B。 */
    private static final CpServiceKey SERVICE_B = CpServiceKey.of(NAMESPACE, "default", "service-b");
    /** 测试实例键（属于服务 A）。 */
    private static final CpInstanceKey INSTANCE_A = CpInstanceKey.of(SERVICE_A, "10.0.0.1", 8080);

    /** 默认幂等策略（保留窗口 1 天、容量充裕、响应体上限 64KB）。 */
    private static IdempotencyPolicy defaultPolicy() {
        return IdempotencyPolicy.of(86_400_000L, 1000, 64 * 1024);
    }

    /** 构造持久实例写入命令。 */
    private static CpCommand instanceCommand(String idempotencyKey, long proposedAtMs, int weight) {
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, weight,
                Collections.singletonMap("version", "v1"), "http", "az1", "bj", "1.0.0", "default");
        return CpCommandCodec.createCommand("alice", idempotencyKey, proposedAtMs,
                PersistentInstanceWrite.of(INSTANCE_A, spec));
    }

    /** 幂等重复命中：返回与首次完全一致的结果（含 cpRev/资源版本），不重复修改状态、不产生受影响服务。 */
    @Test
    void duplicateIdempotencyKeyReturnsOriginalResultWithoutReapplying() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpCommand command = instanceCommand("idem-1", 1000L, 100);

        CpApplyResult first = stateMachine.apply(1L, command);
        assertThat(first.replayed()).isFalse();
        assertThat(first.result().code()).isEqualTo(ErrorCode.OK);
        assertThat(first.result().cpRev()).isEqualTo(1L);
        assertThat(first.result().resourceVersion()).isEqualTo("1");
        assertThat(first.affectedServices()).containsExactly(SERVICE_A);

        CpApplyResult second = stateMachine.apply(2L, command);
        assertThat(second.replayed()).isTrue();
        assertThat(second.result()).isEqualTo(first.result());
        assertThat(second.affectedServices()).isEmpty();
        assertThat(stateMachine.appliedIndex()).isEqualTo(2L);

        // 状态只写入一次：资源版本/更新时间仍为首次 apply 的值。
        PersistentInstance stored = stateMachine.persistentInstance(INSTANCE_A);
        assertThat(stored.resourceVersion()).isEqualTo("1");
        assertThat(stored.updatedAtMs()).isEqualTo(1000L);
    }

    /** 相同幂等键但请求内容不同：返回 IDEMPOTENCY_CONFLICT，不执行也不覆盖原记录。 */
    @Test
    void sameKeyDifferentPayloadReturnsConflict() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpCommand first = instanceCommand("idem-1", 1000L, 100);
        CpCommand different = instanceCommand("idem-1", 1001L, 200);

        CpApplyResult firstResult = stateMachine.apply(1L, first);
        CpApplyResult conflict = stateMachine.apply(2L, different);

        assertThat(conflict.replayed()).isFalse();
        assertThat(conflict.result().code()).isEqualTo(ErrorCode.IDEMPOTENCY_CONFLICT);
        assertThat(conflict.affectedServices()).isEmpty();
        // 原实例权重未被冲突请求修改。
        assertThat(stateMachine.persistentInstance(INSTANCE_A).weight()).isEqualTo(100);
        // 再次提交原始请求仍命中首次结果。
        CpApplyResult replay = stateMachine.apply(3L, first);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.result()).isEqualTo(firstResult.result());
    }

    /** 幂等表与业务状态随快照恢复，恢复后重复请求仍返回首次结果。 */
    @Test
    void snapshotRestorePreservesStateAndIdempotency() {
        CpStateMachine source = new CpStateMachine(defaultPolicy());
        CpCommand command = instanceCommand("idem-snap", 1000L, 100);
        CpApplyResult original = source.apply(5L, command);
        source.apply(6L, CpCommandCodec.createCommand("bob", "", 1100L,
                NamespaceWrite.of(NAMESPACE, "desc", true)));

        CpStateSnapshot snapshot = source.snapshot();
        CpStateMachine restored = new CpStateMachine(defaultPolicy());
        restored.restore(snapshot);

        assertThat(restored.appliedIndex()).isEqualTo(6L);
        assertThat(restored.lastProposedAtMs()).isEqualTo(1100L);
        assertThat(restored.persistentInstance(INSTANCE_A)).isEqualTo(source.persistentInstance(INSTANCE_A));
        assertThat(restored.namespaces()).containsKey(NAMESPACE);
        assertThat(restored.idempotencyEntryCount()).isEqualTo(source.idempotencyEntryCount());

        CpApplyResult replay = restored.apply(7L, command);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.result()).isEqualTo(original.result());
        assertThat(replay.affectedServices()).isEmpty();
    }

    /** 两个副本按相同日志顺序 apply，同一 proposedAtMs 水位下的 GC 结果与指标完全一致。 */
    @Test
    void idempotencyGcIsDeterministicAcrossReplicas() {
        IdempotencyPolicy policy = IdempotencyPolicy.of(1000L, 100, 64 * 1024);
        MetricsRegistry metricsA = new MetricsRegistry();
        MetricsRegistry metricsB = new MetricsRegistry();
        CpStateMachine replicaA = new CpStateMachine(policy, metricsA);
        CpStateMachine replicaB = new CpStateMachine(policy, metricsB);

        CpCommand write = instanceCommand("gc-key", 1000L, 100);
        replicaA.apply(1L, write);
        replicaB.apply(1L, write);
        // 不带幂等键的普通写也携带日志时间，用于推进水位并确定性触发 GC。
        CpCommand heartbeatTime = CpCommandCodec.createCommand("bob", "", 2500L,
                NamespaceWrite.of(NAMESPACE, "desc", true));
        replicaA.apply(2L, heartbeatTime);
        replicaB.apply(2L, heartbeatTime);

        assertThat(replicaA.idempotencyEntryCount()).isZero();
        assertThat(replicaB.idempotencyEntryCount()).isZero();
        assertThat(metricsA.value(MetricNames.CP_IDEMPOTENCY_GC_TOTAL))
                .isEqualTo(metricsB.value(MetricNames.CP_IDEMPOTENCY_GC_TOTAL))
                .isEqualTo(1L);

        // 记录过期后同一 key 再次提交视为新写：两个副本返回一致的新结果。
        CpApplyResult replayA = replicaA.apply(3L, write);
        CpApplyResult replayB = replicaB.apply(3L, write);
        assertThat(replayA.replayed()).isFalse();
        assertThat(replayB.replayed()).isFalse();
        assertThat(replayA.result()).isEqualTo(replayB.result());
        assertThat(replayA.result().cpRev()).isEqualTo(3L);
    }

    /** 命名空间/配额变更只把既有受影响服务加入 affectedServices；ACL 不推进任何服务 cpRev。 */
    @Test
    void affectedServicesArePrecisePerOperation() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());

        CpApplyResult createdA = stateMachine.apply(1L, instanceCommand("a", 100L, 10));
        assertThat(createdA.affectedServices()).containsExactly(SERVICE_A);

        CpServiceKey instanceBKey = CpServiceKey.of(NAMESPACE, "default", "service-b");
        CpCommand createB = CpCommandCodec.createCommand("alice", "b", 101L,
                PersistentInstanceWrite.of(CpInstanceKey.of(instanceBKey, "10.0.0.2", 8080),
                        PersistentInstanceSpec.of("inst-2", true, 10, null, "http", "", "", "", "default")));
        CpApplyResult createdB = stateMachine.apply(2L, createB);
        assertThat(createdB.affectedServices()).containsExactly(SERVICE_B);

        CpApplyResult namespace = stateMachine.apply(3L, CpCommandCodec.createCommand("admin", "", 102L,
                NamespaceWrite.of(NAMESPACE, "desc", true)));
        assertThat(namespace.affectedServices()).containsExactly(SERVICE_A, SERVICE_B);

        CpApplyResult wildcardQuota = stateMachine.apply(4L, CpCommandCodec.createCommand("admin", "", 103L,
                QuotaPolicyWrite.of(QuotaPolicy.of(NAMESPACE, "*", 1000, 100))));
        assertThat(wildcardQuota.affectedServices()).containsExactly(SERVICE_A, SERVICE_B);

        CpApplyResult exactQuota = stateMachine.apply(5L, CpCommandCodec.createCommand("admin", "", 104L,
                QuotaPolicyWrite.of(QuotaPolicy.of(NAMESPACE, "service-a", 100, 10))));
        assertThat(exactQuota.affectedServices()).containsExactly(SERVICE_A);

        CpApplyResult acl = stateMachine.apply(6L, CpCommandCodec.createCommand("admin", "", 105L,
                AclEntryWrite.of(AclEntry.of("e1", "alice", NAMESPACE, "service-a", "WRITE", true))));
        assertThat(acl.affectedServices()).isEmpty();
        assertThat(stateMachine.aclEntries()).containsKey("e1");
    }

    /** 损坏载荷转换为确定性 INVALID_ARGUMENT 且不抛异常、不修改业务状态；同一幂等键重试返回一致失败。 */
    @Test
    void corruptPayloadYieldsDeterministicInvalidArgument() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpCommand corrupt = CpCommand.of(CpOperation.PUT_PERSISTENT_INSTANCE, "alice", "bad-key", "bad-hash",
                1000L, new byte[]{1, 2, 3});

        CpApplyResult result = stateMachine.apply(1L, corrupt);
        assertThat(result.result().code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(result.affectedServices()).isEmpty();
        assertThat(stateMachine.persistentInstances()).isEmpty();
        assertThat(stateMachine.appliedIndex()).isEqualTo(1L);

        CpApplyResult replay = stateMachine.apply(2L, corrupt);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.result()).isEqualTo(result.result());
    }
}
