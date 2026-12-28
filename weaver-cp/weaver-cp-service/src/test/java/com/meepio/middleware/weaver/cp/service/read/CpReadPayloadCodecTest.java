package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.service.support.CpTestFixtures;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link CpReadPayloadCodec} 字段布局、排序稳定与确定性编码测试。 */
class CpReadPayloadCodecTest {
    @Test
    void serviceProjectionEncodingIsDeterministicAndOrdered() throws IOException {
        CpServiceKey key = CpServiceKey.of("prod", "default", "order");
        Map<String, String> meta1 = new HashMap<String, String>();
        meta1.put("z", "last");
        meta1.put("a", "first");
        PersistentInstance first = CpTestFixtures.instance(key, "10.0.0.1", 8080, "i-1", 10, meta1, 100L);
        PersistentInstance second = CpTestFixtures.instance(key, "10.0.0.2", 8080, "i-2", 20,
                new HashMap<String, String>(), 200L);
        // 故意逆序放入 Map，验证编码结果按实例键升序输出。
        Map<CpInstanceKey, PersistentInstance> instances = new HashMap<CpInstanceKey, PersistentInstance>();
        instances.put(second.key(), second);
        instances.put(first.key(), first);
        CpStateSnapshot snapshot = new CpStateSnapshot(instances,
                new TreeMap<CpServiceKey, com.meepio.middleware.weaver.cp.model.policy.ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(),
                new TreeMap<com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey,
                        com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord>(),
                0L, 0L, 5L);
        CpServiceProjection projection = snapshot.persistentInstancesOf(key).isEmpty()
                ? CpServiceProjection.empty(key)
                : CpServiceProjection.of(key, 5L, snapshot.persistentInstancesOf(key), null, null, null);

        byte[] encoded = CpReadPayloadCodec.encodeServiceProjection(projection);
        byte[] again = CpReadPayloadCodec.encodeServiceProjection(projection);
        assertThat(Arrays.equals(encoded, again)).isTrue();

        Reader reader = new Reader(encoded);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.FORMAT_VERSION);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.KIND_SERVICE);
        assertThat(reader.string()).isEqualTo("prod");
        assertThat(reader.string()).isEqualTo("order");
        assertThat(reader.string()).isEqualTo("default"); // group
        assertThat(reader.bool()).isFalse(); // 无服务策略
        assertThat(reader.bool()).isFalse(); // 无命名空间配置
        assertThat(reader.bool()).isFalse(); // 无配额策略
        assertThat(reader.in.readInt()).isEqualTo(2);
        // 第一条必须是 host 更小的 10.0.0.1，且 metadata key 按字典序 a、z 输出。
        assertThat(reader.string()).isEqualTo("10.0.0.1");
        assertThat(reader.in.readInt()).isEqualTo(8080);
        assertThat(reader.string()).isEqualTo("i-1");
        assertThat(reader.bool()).isTrue();
        assertThat(reader.in.readInt()).isEqualTo(10);
        assertThat(reader.string()).isEqualTo("grpc");
        assertThat(reader.string()).isEqualTo("az1");
        assertThat(reader.string()).isEqualTo("cn-north");
        assertThat(reader.string()).isEqualTo("v1");
        assertThat(reader.string()).isEqualTo("default"); // cluster（v3 实例属性）
        assertThat(reader.string()).isEqualTo("rv-100");
        assertThat(reader.in.readLong()).isEqualTo(100L);
        assertThat(reader.stringMap()).containsExactly("a", "first", "z", "last");
    }

    @Test
    void namespaceAndQuotaEncodeFoundFlags() throws IOException {
        byte[] notFound = CpReadPayloadCodec.encodeNamespace(null);
        Reader missing = new Reader(notFound);
        assertThat(missing.u8()).isEqualTo(CpReadPayloadCodec.FORMAT_VERSION);
        assertThat(missing.u8()).isEqualTo(CpReadPayloadCodec.KIND_NAMESPACE);
        assertThat(missing.bool()).isFalse();
        assertThat(missing.in.available()).isZero();

        NamespaceConfig config = NamespaceConfig.of("prod", "production", true, 3000L);
        Reader found = new Reader(CpReadPayloadCodec.encodeNamespace(config));
        found.u8();
        found.u8();
        assertThat(found.bool()).isTrue();
        assertThat(found.string()).isEqualTo("prod");
        assertThat(found.string()).isEqualTo("production");
        assertThat(found.bool()).isTrue();
        assertThat(found.in.readLong()).isEqualTo(3000L);

        QuotaPolicy quota = QuotaPolicy.of("prod", "*", 100, 10);
        Reader quotaReader = new Reader(CpReadPayloadCodec.encodeQuotaPolicy(quota));
        quotaReader.u8();
        quotaReader.u8();
        assertThat(quotaReader.bool()).isTrue();
        assertThat(quotaReader.string()).isEqualTo("prod");
        assertThat(quotaReader.string()).isEqualTo("*");
        assertThat(quotaReader.in.readInt()).isEqualTo(100);
        assertThat(quotaReader.in.readInt()).isEqualTo(10);
    }

    @Test
    void aclEntriesSortedByEntryId() throws IOException {
        AclEntry b = AclEntry.of("b-entry", "bob", "prod", "order", "WRITE", false);
        AclEntry a = AclEntry.of("a-entry", "alice", "prod", "order", "READ", true);
        byte[] encoded = CpReadPayloadCodec.encodeAclEntries(Arrays.asList(b, a));
        Reader reader = new Reader(encoded);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.FORMAT_VERSION);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.KIND_ACL);
        assertThat(reader.in.readInt()).isEqualTo(2);
        assertThat(reader.string()).isEqualTo("a-entry");
        assertThat(reader.string()).isEqualTo("alice");
        assertThat(reader.string()).isEqualTo("prod");
        assertThat(reader.string()).isEqualTo("order");
        assertThat(reader.string()).isEqualTo("READ");
        assertThat(reader.bool()).isTrue();
        assertThat(reader.string()).isEqualTo("b-entry");
    }

    @Test
    void probePolicyEncodeFoundFlagAndFields() throws IOException {
        byte[] notFound = CpReadPayloadCodec.encodeProbePolicy(null);
        Reader missing = new Reader(notFound);
        assertThat(missing.u8()).isEqualTo(CpReadPayloadCodec.FORMAT_VERSION);
        assertThat(missing.u8()).isEqualTo(CpReadPayloadCodec.KIND_PROBE);
        assertThat(missing.bool()).isFalse();
        assertThat(missing.in.available()).isZero();

        CpServiceKey serviceKey = CpServiceKey.of("prod", "canary", "order");
        ServiceProbePolicy policy = ServiceProbePolicy.of(serviceKey, true, "grpc", "/healthz", 9090,
                "orders.Orders", 2_000L, 300L, 4, 2, 5000L);
        byte[] encoded = CpReadPayloadCodec.encodeProbePolicy(policy);
        Reader reader = new Reader(encoded);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.FORMAT_VERSION);
        assertThat(reader.u8()).isEqualTo(CpReadPayloadCodec.KIND_PROBE);
        assertThat(reader.bool()).isTrue();
        assertThat(reader.string()).isEqualTo("prod");
        assertThat(reader.string()).isEqualTo("order");
        assertThat(reader.string()).isEqualTo("canary"); // group
        assertThat(reader.bool()).isTrue();
        assertThat(reader.string()).isEqualTo("grpc");
        assertThat(reader.string()).isEqualTo("/healthz");
        assertThat(reader.in.readInt()).isEqualTo(9090);
        assertThat(reader.string()).isEqualTo("orders.Orders");
        assertThat(reader.in.readLong()).isEqualTo(2_000L);
        assertThat(reader.in.readLong()).isEqualTo(300L);
        assertThat(reader.in.readInt()).isEqualTo(4);
        assertThat(reader.in.readInt()).isEqualTo(2);
        assertThat(reader.in.readLong()).isEqualTo(5000L);
        assertThat(reader.in.available()).isZero();
    }

    /** 测试用最小二进制读取器，按编码格式反向读取并校验字段。 */
    private static final class Reader {
        /** 底层数据流。 */
        final DataInputStream in;

        Reader(byte[] bytes) {
            this.in = new DataInputStream(new ByteArrayInputStream(bytes));
        }

        int u8() throws IOException {
            return in.readUnsignedByte();
        }

        boolean bool() throws IOException {
            return in.readBoolean();
        }

        String string() throws IOException {
            int length = in.readInt();
            byte[] bytes = new byte[length];
            in.readFully(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }

        String[] stringMap() throws IOException {
            int size = in.readInt();
            String[] flat = new String[size * 2];
            for (int i = 0; i < size; i++) {
                flat[i * 2] = string();
                flat[i * 2 + 1] = string();
            }
            return flat;
        }
    }
}
