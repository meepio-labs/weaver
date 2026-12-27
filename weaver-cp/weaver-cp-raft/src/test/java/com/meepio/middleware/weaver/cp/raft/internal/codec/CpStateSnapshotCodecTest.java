package com.meepio.middleware.weaver.cp.raft.internal.codec;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * CP 状态机快照编解码单测：覆盖完整快照往返一致、编码确定性、损坏字节/截断/尾部脏字节拒绝。
 */
class CpStateSnapshotCodecTest {
    /** 测试服务 A。 */
    private static final CpServiceKey SERVICE_A = CpServiceKey.of("ns", "service-a", "default");
    /** 测试实例键。 */
    private static final CpInstanceKey INSTANCE_A = CpInstanceKey.of(SERVICE_A, "10.0.0.1", 8080);

    /** 构造覆盖全部字段的测试快照。 */
    private static CpStateSnapshot fullSnapshot() {
        TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 100,
                new LinkedHashMap<String, String>() {{
                    put("zone", "az1");
                    put("version", "1.0.0");
                }}, "http", "az1", "bj", "1.0.0");
        instances.put(INSTANCE_A, PersistentInstance.of(INSTANCE_A, spec, "42", 1710000000001L));

        TreeMap<CpServiceKey, ServicePolicy> policies = new TreeMap<CpServiceKey, ServicePolicy>();
        policies.put(SERVICE_A, ServicePolicy.of(SERVICE_A, 200,
                Collections.singletonMap("canary", "true"), 1710000000002L));

        TreeMap<String, NamespaceConfig> namespaces = new TreeMap<String, NamespaceConfig>();
        namespaces.put("ns", NamespaceConfig.of("ns", "biz namespace", true, 1710000000003L));

        TreeMap<String, AclEntry> acls = new TreeMap<String, AclEntry>();
        AclEntry acl = AclEntry.of("acl-1", "alice", "ns", "service-a", "READ", true);
        acls.put(acl.entryId(), acl);

        TreeMap<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy quota = QuotaPolicy.of("ns", "service-a", 1000, 20);
        quotas.put(quota.key(), quota);

        TreeMap<CpServiceKey, ServiceProbePolicy> probes = new TreeMap<CpServiceKey, ServiceProbePolicy>();
        probes.put(SERVICE_A, ServiceProbePolicy.of(SERVICE_A, true, "grpc", "/healthz", 9090,
                "orders.Orders", 2_000L, 300L, 4, 2, 1710000000004L));

        TreeMap<IdempotencyKey, IdempotencyRecord> idempotency =
                new TreeMap<IdempotencyKey, IdempotencyRecord>();
        IdempotencyKey key = IdempotencyKey.of("alice", "idem-1");
        CpWriteResult writeResult = CpWriteResult.restore(ErrorCode.OK, "ok",
                "payload-bytes".getBytes(StandardCharsets.UTF_8), 41L, "41");
        idempotency.put(key, IdempotencyRecord.of(key, "hash-1", writeResult, 1710000000000L, 7L));

        return new CpStateSnapshot(instances, policies, namespaces, acls, quotas, probes,
                idempotency, 8L, 1710000000000L, 42L);
    }

    /** 完整快照编码后解码，全部业务字段与水位/索引保持一致。 */
    @Test
    void roundTripPreservesAllFields() {
        CpStateSnapshot snapshot = fullSnapshot();
        byte[] encoded = CpStateSnapshotCodec.encode(snapshot);
        CpStateSnapshot decoded = CpStateSnapshotCodec.decode(encoded);

        assertThat(decoded.appliedIndex()).isEqualTo(42L);
        assertThat(decoded.lastProposedAtMs()).isEqualTo(1710000000000L);
        assertThat(decoded.idempotencySequence()).isEqualTo(8L);
        assertThat(decoded.persistentInstances()).containsOnlyKeys(INSTANCE_A);
        PersistentInstance instance = decoded.persistentInstances().get(INSTANCE_A);
        assertThat(instance.resourceVersion()).isEqualTo("42");
        assertThat(instance.spec().weight()).isEqualTo(100);
        assertThat(decoded.servicePolicies().get(SERVICE_A).defaultWeight()).isEqualTo(200);
        assertThat(decoded.namespaces().get("ns").description()).isEqualTo("biz namespace");
        assertThat(decoded.aclEntries()).containsKey("acl-1");
        assertThat(decoded.quotaPolicies().get(QuotaPolicy.keyOf("ns", "service-a")).maxInstances())
                .isEqualTo(1000);
        ServiceProbePolicy probe = decoded.probePolicies().get(SERVICE_A);
        assertThat(probe).isNotNull();
        assertThat(probe.probeType()).isEqualTo("grpc");
        assertThat(probe.port()).isEqualTo(9090);
        assertThat(probe.grpcService()).isEqualTo("orders.Orders");
        assertThat(probe.failureThreshold()).isEqualTo(4);
        assertThat(probe.successThreshold()).isEqualTo(2);
        assertThat(probe.updatedAtMs()).isEqualTo(1710000000004L);

        IdempotencyRecord record = decoded.idempotencyRecords().get(IdempotencyKey.of("alice", "idem-1"));
        assertThat(record.requestHash()).isEqualTo("hash-1");
        assertThat(record.proposedAtMs()).isEqualTo(1710000000000L);
        assertThat(record.recordSeq()).isEqualTo(7L);
        assertThat(record.result()).isEqualTo(writeResultFixture());
    }

    /** 相同业务状态多次编码必须得到完全相同的字节序列（多副本确定性基础）。 */
    @Test
    void encodingIsDeterministic() {
        CpStateSnapshot snapshot = fullSnapshot();
        byte[] first = CpStateSnapshotCodec.encode(snapshot);
        byte[] second = CpStateSnapshotCodec.encode(fullSnapshot());
        assertThat(Arrays.equals(first, second)).isTrue();
    }

    /** 非法魔数、截断字节、尾部脏字节一律拒绝，不允许部分解码。 */
    @Test
    void corruptInputIsRejected() {
        byte[] valid = CpStateSnapshotCodec.encode(fullSnapshot());

        byte[] badMagic = Arrays.copyOf(valid, valid.length);
        badMagic[0] = (byte) 0x00;
        assertThatThrownBy(() -> CpStateSnapshotCodec.decode(badMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");

        byte[] truncated = Arrays.copyOf(valid, valid.length - 1);
        assertThatThrownBy(() -> CpStateSnapshotCodec.decode(truncated))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] trailing = Arrays.copyOf(valid, valid.length + 1);
        trailing[valid.length] = 0x7F;
        assertThatThrownBy(() -> CpStateSnapshotCodec.decode(trailing))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
    }

    /** 历史 v1 快照（末尾无探测策略段）仍可解码，探测策略恢复为空映射。 */
    @Test
    void decodesLegacyV1SnapshotWithoutProbePolicies() {
        // 空探测策略段的 v2 字节末尾 4 字节为 probePolicies.size()=0；去掉该段并将版本号改为 1，
        // 即得到与 v1 布局完全一致的合法历史快照。
        // fullSnapshot 含探测策略，这里改用空策略快照构造 v1 兼容字节。
        CpStateSnapshot full = fullSnapshot();
        CpStateSnapshot snapshotWithoutProbes = new CpStateSnapshot(
                full.persistentInstances(), full.servicePolicies(), full.namespaces(), full.aclEntries(),
                full.quotaPolicies(), full.idempotencyRecords(), full.idempotencySequence(),
                full.lastProposedAtMs(), full.appliedIndex());
        byte[] encodedV2EmptyProbes = CpStateSnapshotCodec.encode(snapshotWithoutProbes);
        byte[] v1 = new byte[encodedV2EmptyProbes.length - 4];
        System.arraycopy(encodedV2EmptyProbes, 0, v1, 0, v1.length);
        v1[4] = 1; // 版本字节改为 1

        CpStateSnapshot decoded = CpStateSnapshotCodec.decode(v1);
        assertThat(decoded.appliedIndex()).isEqualTo(42L);
        assertThat(decoded.servicePolicies()).containsKey(SERVICE_A);
        assertThat(decoded.probePolicies()).isEmpty();
    }

    /** 与 roundTrip 中构造的写结果保持一致，便于断言完整还原。 */
    private static CpWriteResult writeResultFixture() {
        return CpWriteResult.restore(ErrorCode.OK, "ok",
                "payload-bytes".getBytes(StandardCharsets.UTF_8), 41L, "41");
    }
}
