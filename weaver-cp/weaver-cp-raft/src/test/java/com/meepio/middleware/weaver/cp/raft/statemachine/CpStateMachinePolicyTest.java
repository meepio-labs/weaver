package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ProbePolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ServicePolicyWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CP 状态机策略执行单测：覆盖命名空间禁用、持久实例/服务数配额与 ACL 授权（拒绝优先、白名单默认拒绝）。
 */
class CpStateMachinePolicyTest {
    /** 测试命名空间。 */
    private static final String NS = "ns";
    /** 测试服务 A。 */
    private static final CpServiceKey SERVICE_A = CpServiceKey.of(NS, "default", "service-a");
    /** 测试服务 B。 */
    private static final CpServiceKey SERVICE_B = CpServiceKey.of(NS, "default", "service-b");

    private static CpStateMachine newStateMachine() {
        return new CpStateMachine(IdempotencyPolicy.of(86_400_000L, 1000, 64 * 1024));
    }

    private static CpCommand cmd(String principal, long proposedAtMs, CpWritePayload payload) {
        return CpCommandCodec.createCommand(principal, "", proposedAtMs, payload);
    }

    private static CpCommand instanceCmd(String principal, long proposedAtMs, CpServiceKey service, String host) {
        CpInstanceKey key = CpInstanceKey.of(service, host, 8080);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-" + host, true, 100,
                Collections.singletonMap("v", "1"), "http", "az", "bj", "1.0.0", "default");
        return cmd(principal, proposedAtMs, PersistentInstanceWrite.of(key, spec));
    }

    /** 命名空间禁用后新持久实例写入被拒绝（PERMISSION_DENIED），重新启用后恢复。 */
    @Test
    void disabledNamespaceRejectsNewPersistentWrites() {
        CpStateMachine machine = newStateMachine();
        assertThat(machine.apply(1L, cmd("admin", 1000L, NamespaceWrite.of(NS, "d", false)))
                .result().code()).isEqualTo(ErrorCode.OK);

        CpApplyResult denied = machine.apply(2L, instanceCmd("admin", 1100L, SERVICE_A, "10.0.0.1"));
        assertThat(denied.result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(denied.result().message()).contains("namespace disabled");
        assertThat(denied.affectedServices()).isEmpty();

        assertThat(machine.apply(3L, cmd("admin", 1200L, NamespaceWrite.of(NS, "d", true)))
                .result().code()).isEqualTo(ErrorCode.OK);
        assertThat(machine.apply(4L, instanceCmd("admin", 1300L, SERVICE_A, "10.0.0.1"))
                .result().code()).isEqualTo(ErrorCode.OK);
    }

    /** maxInstances 配额：新实例超限 QUOTA_EXCEEDED；更新既有实例不增加计数，允许通过。 */
    @Test
    void quotaLimitsPersistentInstancesAndAllowsUpdates() {
        CpStateMachine machine = newStateMachine();
        assertThat(machine.apply(1L, cmd("admin", 1000L,
                QuotaPolicyWrite.of(QuotaPolicy.of(NS, "service-a", 1, -1))))
                .result().code()).isEqualTo(ErrorCode.OK);

        assertThat(machine.apply(2L, instanceCmd("admin", 1100L, SERVICE_A, "10.0.0.1"))
                .result().code()).isEqualTo(ErrorCode.OK);
        CpApplyResult exceeded = machine.apply(3L, instanceCmd("admin", 1200L, SERVICE_A, "10.0.0.2"));
        assertThat(exceeded.result().code()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
        assertThat(exceeded.result().message()).contains("maxInstances=1");
        // 更新既有实例（同 key）不增加持久实例数量，允许更新权重。
        CpCommand update = instanceCmd("admin", 1300L, SERVICE_A, "10.0.0.1");
        assertThat(machine.apply(4L, update).result().code()).isEqualTo(ErrorCode.OK);
    }

    /** maxServices 配额：新增服务（策略或持久实例）超限拒绝；既有服务不受影响。 */
    @Test
    void quotaLimitsNamespaceServiceCreation() {
        CpStateMachine machine = newStateMachine();
        assertThat(machine.apply(1L, cmd("admin", 1000L,
                QuotaPolicyWrite.of(QuotaPolicy.of(NS, "*", -1, 1))))
                .result().code()).isEqualTo(ErrorCode.OK);

        // service-a 是第一个服务，允许创建策略与实例。
        assertThat(machine.apply(2L, cmd("admin", 1100L,
                ServicePolicyWrite.of(SERVICE_A, 10, Collections.<String, String>emptyMap())))
                .result().code()).isEqualTo(ErrorCode.OK);
        assertThat(machine.apply(3L, instanceCmd("admin", 1200L, SERVICE_A, "10.0.0.1"))
                .result().code()).isEqualTo(ErrorCode.OK);

        // service-b 作为新服务超过 maxServices=1，持久实例与服务策略均被拒绝。
        CpApplyResult newInstance = machine.apply(4L, instanceCmd("admin", 1300L, SERVICE_B, "10.0.0.2"));
        assertThat(newInstance.result().code()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
        assertThat(newInstance.result().message()).contains("maxServices=1");
        CpApplyResult newPolicy = machine.apply(5L, cmd("admin", 1400L,
                ServicePolicyWrite.of(SERVICE_B, 10, Collections.<String, String>emptyMap())));
        assertThat(newPolicy.result().code()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
    }

    /** ACL：按主体+动作+服务授权；显式拒绝优先；已配置 ACL 时未授权主体默认拒绝。 */
    @Test
    void aclEnforcesPrincipalActionAndDenyOverrides() {
        CpStateMachine machine = newStateMachine();
        // 空 ACL 时允许写入第一条 ADMIN 规则（bootstrap）。
        assertThat(machine.apply(1L, cmd("alice", 1000L,
                AclEntryWrite.of(AclEntry.of("allow-admin", "alice", NS, "*", "ADMIN", true))))
                .result().code()).isEqualTo(ErrorCode.OK);
        // alice 授予 bob 对 service-a 的 WRITE 权限。
        assertThat(machine.apply(2L, cmd("alice", 1100L,
                AclEntryWrite.of(AclEntry.of("allow-bob", "bob", NS, "service-a", "WRITE", true))))
                .result().code()).isEqualTo(ErrorCode.OK);
        // alice 显式拒绝自己对 service-a 的 WRITE（拒绝优先于 allow-admin 的 ADMIN 规则不冲突）。
        assertThat(machine.apply(3L, cmd("alice", 1200L,
                AclEntryWrite.of(AclEntry.of("deny-alice", "alice", NS, "service-a", "WRITE", false))))
                .result().code()).isEqualTo(ErrorCode.OK);

        // bob 被允许写 service-a；alice 被显式拒绝；charlie 未授权默认拒绝。
        assertThat(machine.apply(4L, instanceCmd("bob", 1300L, SERVICE_A, "10.0.0.1"))
                .result().code()).isEqualTo(ErrorCode.OK);
        CpApplyResult aliceDenied = machine.apply(5L, instanceCmd("alice", 1400L, SERVICE_A, "10.0.0.2"));
        assertThat(aliceDenied.result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(aliceDenied.result().message()).contains("ACL denied");
        assertThat(machine.apply(6L, instanceCmd("charlie", 1500L, SERVICE_A, "10.0.0.3"))
                .result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);

        // bob 没有 ADMIN 权限，不能写命名空间级配置。
        assertThat(machine.apply(7L, cmd("bob", 1600L, NamespaceWrite.of(NS, "d", true)))
                .result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        // alice 拥有 ADMIN 通配权限，可以写命名空间与额外授予 bob 权限。
        assertThat(machine.apply(8L, cmd("alice", 1700L, NamespaceWrite.of(NS, "d", true)))
                .result().code()).isEqualTo(ErrorCode.OK);
    }

    /** 探测策略写入：成功写入快照且不触发任何服务投影更新（affectedServices 为空）。 */
    @Test
    void probePolicyWriteUpdatesSnapshotWithoutAffectingClientProjections() {
        CpStateMachine machine = newStateMachine();
        CpApplyResult result = machine.apply(1L, cmd("admin", 2000L,
                ProbePolicyWrite.of(SERVICE_A, true, "grpc", "/healthz", 9090, "orders.Orders",
                        2_000L, 300L, 4, 2)));

        assertThat(result.result().code()).isEqualTo(ErrorCode.OK);
        assertThat(result.affectedServices()).isEmpty();
        ServiceProbePolicy stored = machine.snapshot().probePolicies().get(SERVICE_A);
        assertThat(stored).isNotNull();
        assertThat(stored.probeType()).isEqualTo(ServiceProbePolicy.TYPE_GRPC);
        assertThat(stored.port()).isEqualTo(9090);
        assertThat(stored.grpcService()).isEqualTo("orders.Orders");
        assertThat(stored.intervalMs()).isEqualTo(2_000L);
        assertThat(stored.timeoutMs()).isEqualTo(300L);
        assertThat(stored.failureThreshold()).isEqualTo(4);
        assertThat(stored.successThreshold()).isEqualTo(2);
        // 更新时间来自命令 proposedAtMs，不使用本地时钟。
        assertThat(stored.updatedAtMs()).isEqualTo(2000L);

        // 从快照恢复后策略仍在，保证 Raft 快照安装后探测策略不丢失。
        CpStateMachine restored = newStateMachine();
        restored.restore(machine.snapshot());
        assertThat(restored.snapshot().probePolicies().get(SERVICE_A)).isEqualTo(stored);
    }

    /** 探测策略受 ADMIN ACL 保护：未授权主体不可修改，已授权主体可正常写入。 */
    @Test
    void probePolicyWriteRequiresAdminAcl() {
        CpStateMachine machine = newStateMachine();
        assertThat(machine.apply(1L, cmd("alice", 1000L,
                AclEntryWrite.of(AclEntry.of("allow-admin", "alice", NS, "*", "ADMIN", true))))
                .result().code()).isEqualTo(ErrorCode.OK);

        ProbePolicyWrite write = ProbePolicyWrite.of(SERVICE_A, true, "tcp", "/", 0, "",
                1_000L, 200L, 3, 2);
        CpApplyResult denied = machine.apply(2L, cmd("bob", 1100L, write));
        assertThat(denied.result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(denied.result().message()).contains("ACL denied");
        assertThat(machine.snapshot().probePolicies()).isEmpty();

        assertThat(machine.apply(3L, cmd("alice", 1200L, write)).result().code()).isEqualTo(ErrorCode.OK);
        assertThat(machine.snapshot().probePolicies()).containsKey(SERVICE_A);
    }

    /** 命名空间禁用后拒绝写入新的探测策略；重新启用后恢复。 */
    @Test
    void disabledNamespaceRejectsProbePolicyWrite() {
        CpStateMachine machine = newStateMachine();
        assertThat(machine.apply(1L, cmd("admin", 1000L, NamespaceWrite.of(NS, "d", false)))
                .result().code()).isEqualTo(ErrorCode.OK);

        ProbePolicyWrite write = ProbePolicyWrite.of(SERVICE_A, true, "http", "/health", 0, "",
                1_000L, 200L, 3, 2);
        CpApplyResult denied = machine.apply(2L, cmd("admin", 1100L, write));
        assertThat(denied.result().code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(denied.result().message()).contains("namespace disabled");

        assertThat(machine.apply(3L, cmd("admin", 1200L, NamespaceWrite.of(NS, "d", true)))
                .result().code()).isEqualTo(ErrorCode.OK);
        assertThat(machine.apply(4L, cmd("admin", 1300L, write)).result().code()).isEqualTo(ErrorCode.OK);
    }
}
