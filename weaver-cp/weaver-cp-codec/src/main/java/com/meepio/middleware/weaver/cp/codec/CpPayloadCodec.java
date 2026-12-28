package com.meepio.middleware.weaver.cp.codec;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Map;

/**
 * CP 写命令载荷的确定性二进制编解码器。
 *
 * <p>每条 {@link CpOperation} 对应固定字段顺序；编码结果与 JVM/平台无关，
 * 可直接作为 Raft 日志条目载荷与幂等 {@code requestHash} 的计算输入。
 * 所有解码失败统一抛出 {@link IllegalArgumentException}，由状态机转换为
 * 全副本一致的 {@code INVALID_ARGUMENT} 业务结果，避免解析异常导致状态分叉。</p>
 *
 * <p>服务键字段布局：namespace、serviceName、group（group 必填非空）。
 * cluster 已下沉为实例属性（编码在实例属性中）。当前版本不做旧格式兼容，直接按新字段布局确定性编码。</p>
 */
public final class CpPayloadCodec {
    private CpPayloadCodec() {
    }

    /**
     * 按载荷实际类型编码为确定性字节。
     *
     * @param payload 写载荷，不能为空
     * @return 确定性编码字节
     * @throws IllegalArgumentException 不支持的载荷类型
     */
    public static byte[] encode(CpWritePayload payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (payload instanceof NamespaceWrite) {
            return encodeNamespaceWrite((NamespaceWrite) payload);
        }
        if (payload instanceof PersistentInstanceWrite) {
            return encodePersistentInstanceWrite((PersistentInstanceWrite) payload);
        }
        if (payload instanceof PersistentInstanceDelete) {
            return encodePersistentInstanceDelete((PersistentInstanceDelete) payload);
        }
        if (payload instanceof ServicePolicyWrite) {
            return encodeServicePolicyWrite((ServicePolicyWrite) payload);
        }
        if (payload instanceof AclEntryWrite) {
            return encodeAclEntryWrite((AclEntryWrite) payload);
        }
        if (payload instanceof QuotaPolicyWrite) {
            return encodeQuotaPolicyWrite((QuotaPolicyWrite) payload);
        }
        if (payload instanceof ProbePolicyWrite) {
            return encodeProbePolicyWrite((ProbePolicyWrite) payload);
        }
        throw new IllegalArgumentException("unsupported CP payload type: " + payload.getClass().getName());
    }

    /**
     * 按操作类型解码载荷，并校验解码结果与操作类型匹配。
     *
     * @param operation 操作类型，不能为空
     * @param bytes     载荷字节，不能为空
     * @return 对应类型的载荷对象
     * @throws IllegalArgumentException 操作类型未知或字节损坏
     */
    public static CpWritePayload decode(CpOperation operation, byte[] bytes) {
        if (operation == null) {
            throw new IllegalArgumentException("operation must not be null");
        }
        switch (operation) {
            case PUT_NAMESPACE:
                return decodeNamespaceWrite(bytes);
            case PUT_PERSISTENT_INSTANCE:
                return decodePersistentInstanceWrite(bytes);
            case DELETE_PERSISTENT_INSTANCE:
                return decodePersistentInstanceDelete(bytes);
            case PUT_SERVICE_POLICY:
                return decodeServicePolicyWrite(bytes);
            case PUT_ACL_ENTRY:
                return decodeAclEntryWrite(bytes);
            case PUT_QUOTA_POLICY:
                return decodeQuotaPolicyWrite(bytes);
            case PUT_PROBE_POLICY:
                return decodeProbePolicyWrite(bytes);
            default:
                throw new IllegalArgumentException("unsupported CP operation: " + operation);
        }
    }

    /**
     * 编码命名空间写入载荷：namespace、description、enabled。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodeNamespaceWrite(NamespaceWrite payload) {
        return CpBinaryIO.encode(out -> {
            CpBinaryIO.writeRequiredString(out, payload.namespace(), "namespace");
            CpBinaryIO.writeString(out, payload.description());
            out.writeBoolean(payload.enabled());
        });
    }

    /** 解码命名空间写入载荷。 */
    public static NamespaceWrite decodeNamespaceWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            String namespace = CpBinaryIO.readRequiredString(in, "namespace");
            String description = CpBinaryIO.readString(in);
            boolean enabled = in.readBoolean();
            return NamespaceWrite.of(namespace, description == null ? "" : description, enabled);
        });
    }

    /**
     * 编码持久实例写入载荷：服务键（四字段）、实例键（host/port）、实例属性（含有序元数据）。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodePersistentInstanceWrite(PersistentInstanceWrite payload) {
        return CpBinaryIO.encode(out -> {
            writeServiceKey(out, payload.key().serviceKey());
            CpBinaryIO.writeRequiredString(out, payload.key().host(), "host");
            out.writeInt(payload.key().port());
            writeInstanceSpec(out, payload.spec());
        });
    }

    /** 解码持久实例写入载荷。 */
    public static PersistentInstanceWrite decodePersistentInstanceWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            CpServiceKey serviceKey = readServiceKey(in);
            String host = CpBinaryIO.readRequiredString(in, "host");
            int port = in.readInt();
            CpInstanceKey key = CpInstanceKey.of(serviceKey, host, port);
            PersistentInstanceSpec spec = readInstanceSpec(in);
            return PersistentInstanceWrite.of(key, spec);
        });
    }

    /**
     * 编码持久实例删除载荷：服务键（四字段）+ host + port。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodePersistentInstanceDelete(PersistentInstanceDelete payload) {
        return CpBinaryIO.encode(out -> {
            writeServiceKey(out, payload.key().serviceKey());
            CpBinaryIO.writeRequiredString(out, payload.key().host(), "host");
            out.writeInt(payload.key().port());
        });
    }

    /** 解码持久实例删除载荷。 */
    public static PersistentInstanceDelete decodePersistentInstanceDelete(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            CpServiceKey serviceKey = readServiceKey(in);
            String host = CpBinaryIO.readRequiredString(in, "host");
            int port = in.readInt();
            return PersistentInstanceDelete.of(CpInstanceKey.of(serviceKey, host, port));
        });
    }

    /**
     * 编码服务策略写入载荷：服务键（四字段）、默认权重、有序属性 Map。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodeServicePolicyWrite(ServicePolicyWrite payload) {
        return CpBinaryIO.encode(out -> {
            writeServiceKey(out, payload.serviceKey());
            out.writeInt(payload.defaultWeight());
            CpBinaryIO.writeStringMap(out, payload.attributes());
        });
    }

    /** 解码服务策略写入载荷。 */
    public static ServicePolicyWrite decodeServicePolicyWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            CpServiceKey serviceKey = readServiceKey(in);
            int defaultWeight = in.readInt();
            Map<String, String> attributes = CpBinaryIO.readStringMap(in);
            return ServicePolicyWrite.of(serviceKey, defaultWeight, attributes);
        });
    }

    /**
     * 编码 ACL 条目写入载荷：entryId、principal、namespace、serviceName、action、allow。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodeAclEntryWrite(AclEntryWrite payload) {
        return CpBinaryIO.encode(out -> {
            AclEntry entry = payload.entry();
            CpBinaryIO.writeRequiredString(out, entry.entryId(), "entryId");
            CpBinaryIO.writeRequiredString(out, entry.principal(), "principal");
            CpBinaryIO.writeRequiredString(out, entry.namespace(), "namespace");
            CpBinaryIO.writeRequiredString(out, entry.serviceName(), "serviceName");
            CpBinaryIO.writeRequiredString(out, entry.action(), "action");
            out.writeBoolean(entry.allow());
        });
    }

    /** 解码 ACL 条目写入载荷。 */
    public static AclEntryWrite decodeAclEntryWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            String entryId = CpBinaryIO.readRequiredString(in, "entryId");
            String principal = CpBinaryIO.readRequiredString(in, "principal");
            String namespace = CpBinaryIO.readRequiredString(in, "namespace");
            String serviceName = CpBinaryIO.readRequiredString(in, "serviceName");
            String action = CpBinaryIO.readRequiredString(in, "action");
            boolean allow = in.readBoolean();
            return AclEntryWrite.of(AclEntry.of(entryId, principal, namespace, serviceName, action, allow));
        });
    }

    /**
     * 编码配额策略写入载荷：namespace、serviceName、maxInstances、maxServices。
     *
     * @param payload 载荷
     * @return 确定性字节
     */
    public static byte[] encodeQuotaPolicyWrite(QuotaPolicyWrite payload) {
        return CpBinaryIO.encode(out -> {
            QuotaPolicy policy = payload.policy();
            CpBinaryIO.writeRequiredString(out, policy.namespace(), "namespace");
            CpBinaryIO.writeRequiredString(out, policy.serviceName(), "serviceName");
            out.writeInt(policy.maxInstances());
            out.writeInt(policy.maxServices());
        });
    }

    /** 解码配额策略写入载荷。 */
    public static QuotaPolicyWrite decodeQuotaPolicyWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            String namespace = CpBinaryIO.readRequiredString(in, "namespace");
            String serviceName = CpBinaryIO.readRequiredString(in, "serviceName");
            int maxInstances = in.readInt();
            int maxServices = in.readInt();
            return QuotaPolicyWrite.of(QuotaPolicy.of(namespace, serviceName, maxInstances, maxServices));
        });
    }

    /**
     * 编码服务级探测策略写入载荷：服务键（四字段）、启用开关、探测类型、路径、端口、gRPC 服务名、
     * 间隔/超时与成功/失败阈值。
     *
     * @param payload 载荷，不能为空
     * @return 确定性字节
     */
    public static byte[] encodeProbePolicyWrite(ProbePolicyWrite payload) {
        return CpBinaryIO.encode(out -> {
            writeServiceKey(out, payload.serviceKey());
            out.writeBoolean(payload.enabled());
            CpBinaryIO.writeRequiredString(out, payload.probeType(), "probeType");
            CpBinaryIO.writeString(out, payload.path());
            out.writeInt(payload.port());
            CpBinaryIO.writeString(out, payload.grpcService());
            out.writeLong(payload.intervalMs());
            out.writeLong(payload.timeoutMs());
            out.writeInt(payload.failureThreshold());
            out.writeInt(payload.successThreshold());
        });
    }

    /** 解码服务级探测策略写入载荷；字段损坏时抛 {@link IllegalArgumentException}。 */
    public static ProbePolicyWrite decodeProbePolicyWrite(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            CpServiceKey serviceKey = readServiceKey(in);
            boolean enabled = in.readBoolean();
            String probeType = CpBinaryIO.readRequiredString(in, "probeType");
            String path = CpBinaryIO.readString(in);
            int port = in.readInt();
            String grpcService = CpBinaryIO.readString(in);
            long intervalMs = in.readLong();
            long timeoutMs = in.readLong();
            int failureThreshold = in.readInt();
            int successThreshold = in.readInt();
            return ProbePolicyWrite.of(serviceKey, enabled, probeType, path == null ? "" : path, port,
                    grpcService == null ? "" : grpcService, intervalMs, timeoutMs, failureThreshold,
                    successThreshold);
        });
    }

    /** 写入服务键三字段（namespace、serviceName、group），group 必填非空。 */
    private static void writeServiceKey(DataOutputStream out, CpServiceKey key) throws IOException {
        CpBinaryIO.writeRequiredString(out, key.namespace(), "namespace");
        CpBinaryIO.writeRequiredString(out, key.serviceName(), "serviceName");
        CpBinaryIO.writeRequiredString(out, key.group(), "group");
    }

    /** 读取服务键三字段并还原 {@link CpServiceKey}。 */
    private static CpServiceKey readServiceKey(DataInputStream in) throws IOException {
        String namespace = CpBinaryIO.readRequiredString(in, "namespace");
        String serviceName = CpBinaryIO.readRequiredString(in, "serviceName");
        String group = CpBinaryIO.readRequiredString(in, "group");
        return CpServiceKey.of(namespace, group, serviceName);
    }

    /** 写入实例属性全部字段：instanceId、enabled、weight、metadata、protocol、zone、region、version、cluster。 */
    private static void writeInstanceSpec(DataOutputStream out, PersistentInstanceSpec spec) throws IOException {
        CpBinaryIO.writeRequiredString(out, spec.instanceId(), "instanceId");
        out.writeBoolean(spec.enabled());
        out.writeInt(spec.weight());
        CpBinaryIO.writeStringMap(out, spec.metadata());
        CpBinaryIO.writeRequiredString(out, spec.protocol(), "protocol");
        CpBinaryIO.writeRequiredString(out, spec.zone(), "zone");
        CpBinaryIO.writeRequiredString(out, spec.region(), "region");
        CpBinaryIO.writeRequiredString(out, spec.version(), "version");
        CpBinaryIO.writeRequiredString(out, spec.cluster(), "cluster");
    }

    /** 读取实例属性全部字段并还原 {@link PersistentInstanceSpec}。 */
    private static PersistentInstanceSpec readInstanceSpec(DataInputStream in) throws IOException {
        String instanceId = CpBinaryIO.readRequiredString(in, "instanceId");
        boolean enabled = in.readBoolean();
        int weight = in.readInt();
        Map<String, String> metadata = CpBinaryIO.readStringMap(in);
        String protocol = CpBinaryIO.readRequiredString(in, "protocol");
        String zone = CpBinaryIO.readRequiredString(in, "zone");
        String region = CpBinaryIO.readRequiredString(in, "region");
        String version = CpBinaryIO.readRequiredString(in, "version");
        String cluster = CpBinaryIO.readRequiredString(in, "cluster");
        return PersistentInstanceSpec.of(instanceId, enabled, weight, metadata, protocol, zone, region, version,
                cluster);
    }
}
