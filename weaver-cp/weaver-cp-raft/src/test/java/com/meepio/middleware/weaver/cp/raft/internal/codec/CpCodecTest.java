package com.meepio.middleware.weaver.cp.raft.internal.codec;

import com.meepio.middleware.weaver.cp.codec.CpPayloadCodec;

import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ProbePolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ServicePolicyWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * CP 确定性二进制编解码单测：验证各载荷/命令往返一致、Map 顺序无关、摘要稳定以及损坏输入拒绝。
 */
class CpCodecTest {
    /** 测试服务键。 */
    private static final CpServiceKey SERVICE = CpServiceKey.of("ns", "default", "order");
    /** 测试实例键。 */
    private static final CpInstanceKey INSTANCE = CpInstanceKey.of(SERVICE, "10.0.0.1", 8080);

    /** 构造固定实例属性，元数据按给定顺序插入。 */
    private static PersistentInstanceSpec spec(Map<String, String> metadata) {
        return PersistentInstanceSpec.of("inst-1", true, 100, metadata, "http", "az1", "bj", "1.0.0", "default");
    }

    /** 持久实例写入载荷：字段完整往返且元数据按 key 排序。 */
    @Test
    void persistentInstanceWriteRoundTrip() {
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        metadata.put("z", "last");
        metadata.put("a", "first");
        byte[] bytes = CpPayloadCodec.encode(PersistentInstanceWrite.of(INSTANCE, spec(metadata)));
        PersistentInstanceWrite decoded = CpPayloadCodec.decodePersistentInstanceWrite(bytes);

        assertThat(decoded.key()).isEqualTo(INSTANCE);
        assertThat(decoded.spec().instanceId()).isEqualTo("inst-1");
        assertThat(decoded.spec().enabled()).isTrue();
        assertThat(decoded.spec().weight()).isEqualTo(100);
        assertThat(decoded.spec().metadata()).containsExactly(org.assertj.core.api.Assertions.entry("a", "first"),
                org.assertj.core.api.Assertions.entry("z", "last"));
        assertThat(decoded.spec().protocol()).isEqualTo("http");
        assertThat(decoded.spec().zone()).isEqualTo("az1");
        assertThat(decoded.spec().region()).isEqualTo("bj");
        assertThat(decoded.spec().version()).isEqualTo("1.0.0");
    }

    /** 相同业务内容的 Map 插入顺序不同，也必须得到完全一致的编码字节。 */
    @Test
    void mapInsertionOrderDoesNotAffectEncoding() {
        Map<String, String> first = new LinkedHashMap<String, String>();
        first.put("k1", "v1");
        first.put("k2", "v2");
        Map<String, String> second = new LinkedHashMap<String, String>();
        second.put("k2", "v2");
        second.put("k1", "v1");

        byte[] a = CpPayloadCodec.encode(PersistentInstanceWrite.of(INSTANCE, spec(first)));
        byte[] b = CpPayloadCodec.encode(PersistentInstanceWrite.of(INSTANCE, spec(second)));
        assertThat(a).isEqualTo(b);
    }

    /** 其余集中载荷的解码结果字段正确。 */
    @Test
    void otherPayloadsRoundTrip() {
        NamespaceWrite namespace = (NamespaceWrite) CpPayloadCodec.decode(CpOperation.PUT_NAMESPACE,
                CpPayloadCodec.encode(NamespaceWrite.of("ns", "desc", true)));
        assertThat(namespace.namespace()).isEqualTo("ns");
        assertThat(namespace.description()).isEqualTo("desc");
        assertThat(namespace.enabled()).isTrue();

        PersistentInstanceDelete delete = (PersistentInstanceDelete) CpPayloadCodec.decode(
                CpOperation.DELETE_PERSISTENT_INSTANCE, CpPayloadCodec.encode(PersistentInstanceDelete.of(INSTANCE)));
        assertThat(delete.key()).isEqualTo(INSTANCE);

        Map<String, String> attrs = new LinkedHashMap<String, String>();
        attrs.put("gray", "10");
        ServicePolicyWrite policy = (ServicePolicyWrite) CpPayloadCodec.decode(CpOperation.PUT_SERVICE_POLICY,
                CpPayloadCodec.encode(ServicePolicyWrite.of(SERVICE, 50, attrs)));
        assertThat(policy.serviceKey()).isEqualTo(SERVICE);
        assertThat(policy.defaultWeight()).isEqualTo(50);
        assertThat(policy.attributes()).containsEntry("gray", "10");

        AclEntry acl = AclEntry.of("e1", "alice", "ns", "order", "WRITE", true);
        AclEntryWrite aclWrite = (AclEntryWrite) CpPayloadCodec.decode(CpOperation.PUT_ACL_ENTRY,
                CpPayloadCodec.encode(AclEntryWrite.of(acl)));
        assertThat(aclWrite.entry()).isEqualTo(acl);

        QuotaPolicy quota = QuotaPolicy.of("ns", "order", 100, 10);
        QuotaPolicyWrite quotaWrite = (QuotaPolicyWrite) CpPayloadCodec.decode(CpOperation.PUT_QUOTA_POLICY,
                CpPayloadCodec.encode(QuotaPolicyWrite.of(quota)));
        assertThat(quotaWrite.policy()).isEqualTo(quota);

        ProbePolicyWrite probeWrite = (ProbePolicyWrite) CpPayloadCodec.decode(CpOperation.PUT_PROBE_POLICY,
                CpPayloadCodec.encode(ProbePolicyWrite.of(SERVICE, true, "grpc", "/healthz", 9091,
                        "orders.Orders", 2_000L, 300L, 4, 2)));
        assertThat(probeWrite.serviceKey()).isEqualTo(SERVICE);
        assertThat(probeWrite.enabled()).isTrue();
        assertThat(probeWrite.probeType()).isEqualTo("grpc");
        assertThat(probeWrite.path()).isEqualTo("/healthz");
        assertThat(probeWrite.port()).isEqualTo(9091);
        assertThat(probeWrite.grpcService()).isEqualTo("orders.Orders");
        assertThat(probeWrite.intervalMs()).isEqualTo(2_000L);
        assertThat(probeWrite.timeoutMs()).isEqualTo(300L);
        assertThat(probeWrite.failureThreshold()).isEqualTo(4);
        assertThat(probeWrite.successThreshold()).isEqualTo(2);
    }

    /** group 作为服务键一等字段参与载荷往返，非默认分组保持不变。 */
    @Test
    void preservesNonDefaultGroupInPayload() {
        CpServiceKey grayService = CpServiceKey.of("ns", "gray", "order");
        CpInstanceKey grayInstance = CpInstanceKey.of(grayService, "10.0.0.8", 8088);
        byte[] bytes = CpPayloadCodec.encode(PersistentInstanceDelete.of(grayInstance));
        PersistentInstanceDelete decoded = CpPayloadCodec.decodePersistentInstanceDelete(bytes);
        assertThat(decoded.key()).isEqualTo(grayInstance);
        assertThat(decoded.key().serviceKey().group()).isEqualTo("gray");
    }

    /** 命令编码往返一致，且 requestHash 对操作类型与载荷敏感、可复现。 */
    @Test
    void commandRoundTripAndRequestHash() {
        CpCommand command = CpCommandCodec.createCommand("alice", "idem-1", 123456789L,
                NamespaceWrite.of("ns", "desc", true));
        byte[] bytes = CpCommandCodec.encode(command);
        CpCommand decoded = CpCommandCodec.decode(bytes);

        assertThat(decoded.operation()).isEqualTo(CpOperation.PUT_NAMESPACE);
        assertThat(decoded.principal()).isEqualTo("alice");
        assertThat(decoded.idempotencyKey()).isEqualTo("idem-1");
        assertThat(decoded.requestHash()).isEqualTo(command.requestHash());
        assertThat(decoded.proposedAtMs()).isEqualTo(123456789L);
        assertThat(decoded.payload()).isEqualTo(command.payload());
        assertThat(CpCommandCodec.encode(decoded)).isEqualTo(bytes);

        byte[] payload = CpPayloadCodec.encode(NamespaceWrite.of("ns", "desc", true));
        assertThat(CpCommandCodec.requestHash(CpOperation.PUT_NAMESPACE, payload))
                .isEqualTo(command.requestHash())
                .isNotEqualTo(CpCommandCodec.requestHash(CpOperation.PUT_SERVICE_POLICY, payload));
        assertThat(CpCommandCodec.requestHash(CpOperation.PUT_NAMESPACE, payload))
                .isNotEqualTo(CpCommandCodec.requestHash(CpOperation.PUT_NAMESPACE,
                        CpPayloadCodec.encode(NamespaceWrite.of("ns", "other", true))));
    }

    /** 损坏输入（尾部脏字节、截断、错误魔数）必须抛出 IllegalArgumentException。 */
    @Test
    void corruptInputRejected() {
        byte[] encoded = CpCommandCodec.encode(CpCommandCodec.createCommand("alice", "", 1L,
                NamespaceWrite.of("ns", "", true)));
        byte[] trailing = new byte[encoded.length + 1];
        System.arraycopy(encoded, 0, trailing, 0, encoded.length);
        trailing[encoded.length] = 1;
        assertThatThrownBy(() -> CpCommandCodec.decode(trailing)).isInstanceOf(IllegalArgumentException.class);

        byte[] truncated = new byte[encoded.length - 3];
        System.arraycopy(encoded, 0, truncated, 0, truncated.length);
        assertThatThrownBy(() -> CpCommandCodec.decode(truncated)).isInstanceOf(IllegalArgumentException.class);

        byte[] badMagic = encoded.clone();
        badMagic[0] = 0;
        assertThatThrownBy(() -> CpCommandCodec.decode(badMagic)).isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> CpPayloadCodec.decode(CpOperation.PUT_NAMESPACE, new byte[]{0, 0, 0, 5, 1}))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
