package com.meepio.middleware.weaver.cp.raft.internal.codec;

import com.meepio.middleware.weaver.cp.codec.CpBinaryIO;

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

import java.util.Map;
import java.util.TreeMap;

/**
 * {@link CpStateSnapshot} 的确定性二进制编解码器（RaftStateMachineSnapshot 内容体格式）。
 *
 * <p>设计约束：</p>
 * <ul>
 *   <li>字段顺序、Map 遍历顺序完全固定，相同状态在所有节点/所有 JVM 上编码得到完全一致的字节；</li>
 *   <li>快照内容包含权威元数据 + 幂等表 + 幂等写入序号 + proposedAtMs 水位 + appliedIndex，
 *       与 {@link CpStateSnapshot} 一一对应，保证快照恢复后幂等表继续生效；</li>
 *   <li>解码严格校验魔数、版本、条目数上界、重复 key、枚举序号与尾部脏字节，损坏快照直接失败，
 *       不会用半截状态覆盖运行中状态机；</li>
 *   <li>格式版本独立于命令编码版本：快照布局变更时递增 {@code VERSION} 并保留旧版本解码分支；
 *       当前 VERSION=2 在 v1 布局末尾追加服务级探测策略映射，仍可解码 v1 快照（探测策略为空）。</li>
 * </ul>
 *
 * <p>无状态工具类，线程安全。</p>
 */
public final class CpStateSnapshotCodec {
    /** 快照编码魔数（ASCII "WVSS"，Weaver State Snapshot）。 */
    private static final int MAGIC = 0x57565353;
    /** 当前快照格式版本号。 */
    private static final byte VERSION = 2;
    /** 支持解码的最低历史版本号（v1：无服务级探测策略段）。 */
    private static final byte MIN_SUPPORTED_VERSION = 1;

    private CpStateSnapshotCodec() {
    }

    /**
     * 将状态机快照编码为确定性字节。
     *
     * @param snapshot 状态机快照，不能为空
     * @return 确定性编码字节
     */
    public static byte[] encode(final CpStateSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        return CpBinaryIO.encode(out -> {
            out.writeInt(MAGIC);
            out.writeByte(VERSION);
            // 先写全局水位，再写各有序集合，保证相同状态字节顺序唯一。
            CpBinaryIO.writeLong(out, snapshot.appliedIndex());
            CpBinaryIO.writeLong(out, snapshot.lastProposedAtMs());
            CpBinaryIO.writeLong(out, snapshot.idempotencySequence());

            // 持久实例：TreeMap 已按 CpInstanceKey 自然序排好，直接遍历即可。
            Map<CpInstanceKey, PersistentInstance> instances = snapshot.persistentInstances();
            out.writeInt(instances.size());
            for (Map.Entry<CpInstanceKey, PersistentInstance> entry : instances.entrySet()) {
                CpInstanceKey key = entry.getKey();
                PersistentInstance instance = entry.getValue();
                writeServiceKey(out, key.serviceKey());
                CpBinaryIO.writeRequiredString(out, key.host(), "instance.host");
                out.writeInt(key.port());
                writeInstanceSpec(out, instance.spec());
                CpBinaryIO.writeRequiredString(out, instance.resourceVersion(), "instance.resourceVersion");
                CpBinaryIO.writeLong(out, instance.updatedAtMs());
            }

            // 服务策略：按 CpServiceKey 自然序遍历。
            Map<CpServiceKey, ServicePolicy> policies = snapshot.servicePolicies();
            out.writeInt(policies.size());
            for (Map.Entry<CpServiceKey, ServicePolicy> entry : policies.entrySet()) {
                ServicePolicy policy = entry.getValue();
                writeServiceKey(out, policy.serviceKey());
                out.writeInt(policy.defaultWeight());
                CpBinaryIO.writeStringMap(out, policy.attributes());
                CpBinaryIO.writeLong(out, policy.updatedAtMs());
            }

            // 命名空间配置：按名称字典序遍历。
            Map<String, NamespaceConfig> namespaces = snapshot.namespaces();
            out.writeInt(namespaces.size());
            for (Map.Entry<String, NamespaceConfig> entry : namespaces.entrySet()) {
                NamespaceConfig config = entry.getValue();
                CpBinaryIO.writeRequiredString(out, config.namespace(), "namespace.namespace");
                CpBinaryIO.writeString(out, config.description());
                out.writeBoolean(config.enabled());
                CpBinaryIO.writeLong(out, config.updatedAtMs());
            }

            // ACL 条目：按条目标识字典序遍历。
            Map<String, AclEntry> aclEntries = snapshot.aclEntries();
            out.writeInt(aclEntries.size());
            for (Map.Entry<String, AclEntry> entry : aclEntries.entrySet()) {
                AclEntry acl = entry.getValue();
                CpBinaryIO.writeRequiredString(out, acl.entryId(), "acl.entryId");
                CpBinaryIO.writeRequiredString(out, acl.principal(), "acl.principal");
                CpBinaryIO.writeString(out, acl.namespace());
                CpBinaryIO.writeString(out, acl.serviceName());
                CpBinaryIO.writeString(out, acl.action());
                out.writeBoolean(acl.allow());
            }

            // 配额策略：按配额键字典序遍历。
            Map<String, QuotaPolicy> quotas = snapshot.quotaPolicies();
            out.writeInt(quotas.size());
            for (Map.Entry<String, QuotaPolicy> entry : quotas.entrySet()) {
                QuotaPolicy quota = entry.getValue();
                CpBinaryIO.writeRequiredString(out, quota.namespace(), "quota.namespace");
                CpBinaryIO.writeRequiredString(out, quota.serviceName(), "quota.serviceName");
                out.writeInt(quota.maxInstances());
                out.writeInt(quota.maxServices());
            }

            // 幂等表记录：按 IdempotencyKey 自然序遍历；完整保存首次业务结果保证重放一致。
            Map<IdempotencyKey, IdempotencyRecord> records = snapshot.idempotencyRecords();
            out.writeInt(records.size());
            for (Map.Entry<IdempotencyKey, IdempotencyRecord> entry : records.entrySet()) {
                IdempotencyRecord record = entry.getValue();
                CpBinaryIO.writeRequiredString(out, record.key().principalId(), "idempotency.principalId");
                CpBinaryIO.writeRequiredString(out, record.key().idempotencyKey(), "idempotency.key");
                CpBinaryIO.writeRequiredString(out, record.requestHash(), "idempotency.requestHash");
                CpBinaryIO.writeLong(out, record.proposedAtMs());
                CpBinaryIO.writeLong(out, record.recordSeq());
                CpWriteResult result = record.result();
                out.writeInt(result.code().ordinal());
                CpBinaryIO.writeString(out, result.message());
                CpBinaryIO.writeBytes(out, result.payload(), CpBinaryIO.MAX_BYTES);
                CpBinaryIO.writeLong(out, result.cpRev());
                CpBinaryIO.writeString(out, result.resourceVersion());
            }

            // 服务级探测策略：按 CpServiceKey 自然序遍历（v2 追加段，位于快照末尾便于 v1 兼容解码）。
            Map<CpServiceKey, ServiceProbePolicy> probePolicies = snapshot.probePolicies();
            out.writeInt(probePolicies.size());
            for (Map.Entry<CpServiceKey, ServiceProbePolicy> entry : probePolicies.entrySet()) {
                ServiceProbePolicy policy = entry.getValue();
                writeServiceKey(out, policy.serviceKey());
                out.writeBoolean(policy.enabled());
                CpBinaryIO.writeRequiredString(out, policy.probeType(), "probe.probeType");
                CpBinaryIO.writeString(out, policy.path());
                out.writeInt(policy.port());
                CpBinaryIO.writeString(out, policy.grpcService());
                out.writeLong(policy.intervalMs());
                out.writeLong(policy.timeoutMs());
                out.writeInt(policy.failureThreshold());
                out.writeInt(policy.successThreshold());
                out.writeLong(policy.updatedAtMs());
            }
        });
    }

    /**
     * 从确定性字节还原状态机快照。
     *
     * <p>任一字段损坏、越界、重复 key 或尾部存在多余字节时抛出 {@link IllegalArgumentException}，
     * 由调用方（快照加载逻辑）拒绝安装并返回失败，禁止部分加载。</p>
     *
     * @param bytes 编码字节，不能为空
     * @return 还原后的不可变状态快照
     */
    public static CpStateSnapshot decode(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException("invalid CP snapshot magic: " + magic);
            }
            byte version = in.readByte();
            if (version < MIN_SUPPORTED_VERSION || version > VERSION) {
                throw new IllegalArgumentException("unsupported CP snapshot version: " + version);
            }
            long appliedIndex = CpBinaryIO.readLong(in);
            long lastProposedAtMs = CpBinaryIO.readLong(in);
            long idempotencySequence = CpBinaryIO.readLong(in);

            int instanceCount = readCount(in, "persistentInstances");
            TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
            for (int i = 0; i < instanceCount; i++) {
                CpServiceKey serviceKey = readServiceKey(in);
                String host = CpBinaryIO.readRequiredString(in, "instance.host");
                int port = in.readInt();
                PersistentInstanceSpec spec = readInstanceSpec(in);
                String resourceVersion = CpBinaryIO.readRequiredString(in, "instance.resourceVersion");
                long updatedAtMs = in.readLong();
                CpInstanceKey key = CpInstanceKey.of(serviceKey, host, port);
                if (instances.containsKey(key)) {
                    throw new IllegalArgumentException("duplicate CP instance key in snapshot: " + key);
                }
                instances.put(key, PersistentInstance.of(key, spec, resourceVersion, updatedAtMs));
            }

            int policyCount = readCount(in, "servicePolicies");
            TreeMap<CpServiceKey, ServicePolicy> policies = new TreeMap<CpServiceKey, ServicePolicy>();
            for (int i = 0; i < policyCount; i++) {
                CpServiceKey serviceKey = readServiceKey(in);
                int defaultWeight = in.readInt();
                Map<String, String> attributes = CpBinaryIO.readStringMap(in);
                long updatedAtMs = in.readLong();
                if (policies.containsKey(serviceKey)) {
                    throw new IllegalArgumentException("duplicate CP service policy in snapshot: " + serviceKey);
                }
                policies.put(serviceKey, ServicePolicy.of(serviceKey, defaultWeight, attributes, updatedAtMs));
            }

            int namespaceCount = readCount(in, "namespaces");
            TreeMap<String, NamespaceConfig> namespaces = new TreeMap<String, NamespaceConfig>();
            for (int i = 0; i < namespaceCount; i++) {
                String namespace = CpBinaryIO.readRequiredString(in, "namespace.namespace");
                String description = CpBinaryIO.readString(in);
                boolean enabled = in.readBoolean();
                long updatedAtMs = in.readLong();
                if (namespaces.containsKey(namespace)) {
                    throw new IllegalArgumentException("duplicate CP namespace in snapshot: " + namespace);
                }
                namespaces.put(namespace, NamespaceConfig.of(namespace, description, enabled, updatedAtMs));
            }

            int aclCount = readCount(in, "aclEntries");
            TreeMap<String, AclEntry> aclEntries = new TreeMap<String, AclEntry>();
            for (int i = 0; i < aclCount; i++) {
                String entryId = CpBinaryIO.readRequiredString(in, "acl.entryId");
                String principal = CpBinaryIO.readRequiredString(in, "acl.principal");
                String namespace = CpBinaryIO.readString(in);
                String serviceName = CpBinaryIO.readString(in);
                String action = CpBinaryIO.readString(in);
                boolean allow = in.readBoolean();
                if (aclEntries.containsKey(entryId)) {
                    throw new IllegalArgumentException("duplicate CP ACL entry in snapshot: " + entryId);
                }
                aclEntries.put(entryId, AclEntry.of(entryId, principal, namespace, serviceName, action, allow));
            }

            int quotaCount = readCount(in, "quotaPolicies");
            TreeMap<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
            for (int i = 0; i < quotaCount; i++) {
                String namespace = CpBinaryIO.readRequiredString(in, "quota.namespace");
                String serviceName = CpBinaryIO.readRequiredString(in, "quota.serviceName");
                int maxInstances = in.readInt();
                int maxServices = in.readInt();
                QuotaPolicy quota = QuotaPolicy.of(namespace, serviceName, maxInstances, maxServices);
                if (quotas.containsKey(quota.key())) {
                    throw new IllegalArgumentException("duplicate CP quota policy in snapshot: " + quota.key());
                }
                quotas.put(quota.key(), quota);
            }

            int recordCount = readCount(in, "idempotencyRecords");
            TreeMap<IdempotencyKey, IdempotencyRecord> records = new TreeMap<IdempotencyKey, IdempotencyRecord>();
            ErrorCode[] codes = ErrorCode.values();
            for (int i = 0; i < recordCount; i++) {
                String principal = CpBinaryIO.readRequiredString(in, "idempotency.principalId");
                String idempotencyKeyRaw = CpBinaryIO.readRequiredString(in, "idempotency.key");
                String requestHash = CpBinaryIO.readRequiredString(in, "idempotency.requestHash");
                long proposedAtMs = in.readLong();
                long recordSeq = in.readLong();
                int codeOrdinal = in.readInt();
                if (codeOrdinal < 0 || codeOrdinal >= codes.length) {
                    throw new IllegalArgumentException("invalid CP error code ordinal: " + codeOrdinal);
                }
                String message = CpBinaryIO.readString(in);
                byte[] payload = CpBinaryIO.readBytes(in, CpBinaryIO.MAX_BYTES);
                long cpRev = in.readLong();
                String resourceVersion = CpBinaryIO.readString(in);
                IdempotencyKey key = IdempotencyKey.of(principal, idempotencyKeyRaw);
                if (records.containsKey(key)) {
                    throw new IllegalArgumentException("duplicate CP idempotency record in snapshot: " + key);
                }
                CpWriteResult result = CpWriteResult.restore(codes[codeOrdinal], message, payload, cpRev,
                        resourceVersion);
                records.put(key, IdempotencyRecord.of(key, requestHash, result, proposedAtMs, recordSeq));
            }

            // v1 快照没有探测策略段，按空映射恢复；v2 起读取到快照末尾的探测策略映射。
            TreeMap<CpServiceKey, ServiceProbePolicy> probePolicies = new TreeMap<CpServiceKey, ServiceProbePolicy>();
            if (version >= 2) {
                int probeCount = readCount(in, "probePolicies");
                for (int i = 0; i < probeCount; i++) {
                    CpServiceKey serviceKey = readServiceKey(in);
                    boolean enabled = in.readBoolean();
                    String probeType = CpBinaryIO.readRequiredString(in, "probe.probeType");
                    String path = CpBinaryIO.readString(in);
                    int port = in.readInt();
                    String grpcService = CpBinaryIO.readString(in);
                    long intervalMs = in.readLong();
                    long timeoutMs = in.readLong();
                    int failureThreshold = in.readInt();
                    int successThreshold = in.readInt();
                    long updatedAtMs = in.readLong();
                    ServiceProbePolicy policy = ServiceProbePolicy.of(serviceKey, enabled, probeType,
                            path == null ? "" : path, port, grpcService == null ? "" : grpcService,
                            intervalMs, timeoutMs, failureThreshold, successThreshold, updatedAtMs);
                    if (probePolicies.containsKey(serviceKey)) {
                        throw new IllegalArgumentException("duplicate CP probe policy in snapshot: " + serviceKey);
                    }
                    probePolicies.put(serviceKey, policy);
                }
            }

            return new CpStateSnapshot(instances, policies, namespaces, aclEntries, quotas, probePolicies,
                    records, idempotencySequence, lastProposedAtMs, appliedIndex);
        });
    }

    /** 读取集合适条目数并校验上界，避免损坏快照触发超大内存分配。 */
    private static int readCount(java.io.DataInputStream in, String field) throws java.io.IOException {
        int count = in.readInt();
        if (count < 0 || count > CpBinaryIO.MAX_MAP_ENTRIES) {
            throw new IllegalArgumentException("invalid " + field + " count: " + count);
        }
        return count;
    }

    /** 写出服务键三字段（命名空间、服务名、分组）。 */
    private static void writeServiceKey(java.io.DataOutputStream out, CpServiceKey serviceKey)
            throws java.io.IOException {
        CpBinaryIO.writeRequiredString(out, serviceKey.namespace(), "serviceKey.namespace");
        CpBinaryIO.writeRequiredString(out, serviceKey.serviceName(), "serviceKey.serviceName");
        CpBinaryIO.writeRequiredString(out, serviceKey.cluster(), "serviceKey.cluster");
    }

    /** 读取服务键三字段。 */
    private static CpServiceKey readServiceKey(java.io.DataInputStream in) throws java.io.IOException {
        String namespace = CpBinaryIO.readRequiredString(in, "serviceKey.namespace");
        String serviceName = CpBinaryIO.readRequiredString(in, "serviceKey.serviceName");
        String cluster = CpBinaryIO.readRequiredString(in, "serviceKey.cluster");
        return CpServiceKey.of(namespace, serviceName, cluster);
    }

    /** 写出持久实例业务属性（元数据使用有序字符串 Map 编码）。 */
    private static void writeInstanceSpec(java.io.DataOutputStream out, PersistentInstanceSpec spec)
            throws java.io.IOException {
        CpBinaryIO.writeRequiredString(out, spec.instanceId(), "spec.instanceId");
        out.writeBoolean(spec.enabled());
        out.writeInt(spec.weight());
        CpBinaryIO.writeStringMap(out, spec.metadata());
        CpBinaryIO.writeString(out, spec.protocol());
        CpBinaryIO.writeString(out, spec.zone());
        CpBinaryIO.writeString(out, spec.region());
        CpBinaryIO.writeString(out, spec.version());
    }

    /** 读取持久实例业务属性。 */
    private static PersistentInstanceSpec readInstanceSpec(java.io.DataInputStream in) throws java.io.IOException {
        String instanceId = CpBinaryIO.readRequiredString(in, "spec.instanceId");
        boolean enabled = in.readBoolean();
        int weight = in.readInt();
        Map<String, String> metadata = CpBinaryIO.readStringMap(in);
        String protocol = CpBinaryIO.readString(in);
        String zone = CpBinaryIO.readString(in);
        String region = CpBinaryIO.readString(in);
        String version = CpBinaryIO.readString(in);
        return PersistentInstanceSpec.of(instanceId, enabled, weight, metadata, protocol, zone, region, version);
    }
}
