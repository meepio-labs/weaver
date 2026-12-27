package com.meepio.middleware.weaver.cp.model.state;

import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * CP 状态机全量快照数据（确定性、不可变），对应四类快照中的 {@code RaftStateMachineSnapshot} 内容体。
 *
 * <p>包含：</p>
 * <ul>
 *   <li>权威元数据：持久实例、服务策略、服务级探测策略、命名空间、ACL、配额；</li>
 *   <li>幂等表及其确定性写入序号、最近已 apply 命令的 proposedAtMs 水位、已 apply 索引。</li>
 * </ul>
 *
 * <p>所有 Map 在构造时拷贝到有序 {@link TreeMap} 并包装为不可变，
 * 保证跨节点编码顺序一致、摘要稳定；本类不依赖任何序列化框架。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpStateSnapshot {
    /** 持久实例（按实例键排序）。 */
    private final Map<CpInstanceKey, PersistentInstance> persistentInstances;
    /** 服务策略（按服务键排序）。 */
    private final Map<CpServiceKey, ServicePolicy> servicePolicies;
    /** 服务级探测策略（按服务键排序；只存配置，不存任何健康状态）。 */
    private final Map<CpServiceKey, ServiceProbePolicy> probePolicies;
    /** 命名空间配置（按名称排序）。 */
    private final Map<String, NamespaceConfig> namespaces;
    /** ACL 条目（按条目标识排序）。 */
    private final Map<String, AclEntry> aclEntries;
    /** 配额策略（按配额键排序）。 */
    private final Map<String, QuotaPolicy> quotaPolicies;
    /** 幂等记录（按幂等键排序）。 */
    private final Map<IdempotencyKey, IdempotencyRecord> idempotencyRecords;
    /** 下一次幂等记录写入使用的序号（确定性自增）。 */
    private final long idempotencySequence;
    /** 最近一次 apply 命令的 proposedAtMs 水位（用于确定性 GC 判定）。 */
    private final long lastProposedAtMs;
    /** 最近一次 apply 的 Raft appliedIndex（0 表示尚未 apply）。 */
    private final long appliedIndex;

    /**
     * 构造不可变状态快照；所有入参 Map 做有序防御性拷贝。
     *
     * @param persistentInstances 持久实例映射
     * @param servicePolicies     服务策略映射
     * @param namespaces          命名空间映射
     * @param aclEntries          ACL 条目映射（key 为条目标识）
     * @param quotaPolicies       配额策略映射（key 为配额键）
     * @param idempotencyRecords  幂等记录映射
     * @param idempotencySequence 下一个写入序号
     * @param lastProposedAtMs    最近 apply 命令的 proposedAtMs
     * @param appliedIndex        最近 apply 的 appliedIndex
     */
    public CpStateSnapshot(Map<CpInstanceKey, PersistentInstance> persistentInstances,
                           Map<CpServiceKey, ServicePolicy> servicePolicies,
                           Map<String, NamespaceConfig> namespaces,
                           Map<String, AclEntry> aclEntries,
                           Map<String, QuotaPolicy> quotaPolicies,
                           Map<IdempotencyKey, IdempotencyRecord> idempotencyRecords,
                           long idempotencySequence, long lastProposedAtMs, long appliedIndex) {
        this(persistentInstances, servicePolicies, namespaces, aclEntries, quotaPolicies,
                new TreeMap<CpServiceKey, ServiceProbePolicy>(), idempotencyRecords,
                idempotencySequence, lastProposedAtMs, appliedIndex);
    }

    /**
     * 构造包含服务级探测策略的不可变状态快照；所有入参 Map 做有序防御性拷贝。
     *
     * @param persistentInstances 持久实例映射
     * @param servicePolicies     服务策略映射
     * @param namespaces          命名空间映射
     * @param aclEntries          ACL 条目映射（key 为条目标识）
     * @param quotaPolicies       配额策略映射（key 为配额键）
     * @param probePolicies       服务级探测策略映射（key 为服务键）
     * @param idempotencyRecords  幂等记录映射
     * @param idempotencySequence 下一个写入序号
     * @param lastProposedAtMs    最近 apply 命令的 proposedAtMs
     * @param appliedIndex        最近 apply 的 appliedIndex
     */
    public CpStateSnapshot(Map<CpInstanceKey, PersistentInstance> persistentInstances,
                           Map<CpServiceKey, ServicePolicy> servicePolicies,
                           Map<String, NamespaceConfig> namespaces,
                           Map<String, AclEntry> aclEntries,
                           Map<String, QuotaPolicy> quotaPolicies,
                           Map<CpServiceKey, ServiceProbePolicy> probePolicies,
                           Map<IdempotencyKey, IdempotencyRecord> idempotencyRecords,
                           long idempotencySequence, long lastProposedAtMs, long appliedIndex) {
        this.persistentInstances = immutableCopy(Objects.requireNonNull(persistentInstances, "persistentInstances"));
        this.servicePolicies = immutableCopy(Objects.requireNonNull(servicePolicies, "servicePolicies"));
        this.namespaces = immutableCopy(Objects.requireNonNull(namespaces, "namespaces"));
        this.aclEntries = immutableCopy(Objects.requireNonNull(aclEntries, "aclEntries"));
        this.quotaPolicies = immutableCopy(Objects.requireNonNull(quotaPolicies, "quotaPolicies"));
        this.probePolicies = immutableCopy(Objects.requireNonNull(probePolicies, "probePolicies"));
        this.idempotencyRecords = immutableCopy(Objects.requireNonNull(idempotencyRecords, "idempotencyRecords"));
        this.idempotencySequence = idempotencySequence;
        this.lastProposedAtMs = lastProposedAtMs;
        this.appliedIndex = appliedIndex;
    }

    /**
     * 空状态快照（所有映射为空、序号/水位/索引为 0）。
     *
     * @return 空快照
     */
    public static CpStateSnapshot empty() {
        return new CpStateSnapshot(new TreeMap<CpInstanceKey, PersistentInstance>(),
                new TreeMap<CpServiceKey, ServicePolicy>(), new TreeMap<String, NamespaceConfig>(),
                new TreeMap<String, AclEntry>(), new TreeMap<String, QuotaPolicy>(),
                new TreeMap<CpServiceKey, ServiceProbePolicy>(),
                new TreeMap<IdempotencyKey, IdempotencyRecord>(), 0L, 0L, 0L);
    }

    /** @return 全部持久实例（不可变、有序） */
    public Map<CpInstanceKey, PersistentInstance> persistentInstances() {
        return persistentInstances;
    }

    /** @return 全部服务策略（不可变、有序） */
    public Map<CpServiceKey, ServicePolicy> servicePolicies() {
        return servicePolicies;
    }

    /** @return 全部服务级探测策略（不可变、有序） */
    public Map<CpServiceKey, ServiceProbePolicy> probePolicies() {
        return probePolicies;
    }

    /**
     * 取某服务的探测策略。
     *
     * @param serviceKey 服务键
     * @return 策略可选值
     */
    public Optional<ServiceProbePolicy> probePolicy(CpServiceKey serviceKey) {
        return Optional.ofNullable(probePolicies.get(serviceKey));
    }

    /** @return 全部命名空间配置（不可变、有序） */
    public Map<String, NamespaceConfig> namespaces() {
        return namespaces;
    }

    /** @return 全部 ACL 条目（不可变、有序） */
    public Map<String, AclEntry> aclEntries() {
        return aclEntries;
    }

    /** @return 全部配额策略（不可变、有序） */
    public Map<String, QuotaPolicy> quotaPolicies() {
        return quotaPolicies;
    }

    /** @return 全部幂等记录（不可变、有序） */
    public Map<IdempotencyKey, IdempotencyRecord> idempotencyRecords() {
        return idempotencyRecords;
    }

    /** @return 下一个幂等写入序号 */
    public long idempotencySequence() {
        return idempotencySequence;
    }

    /** @return 最近 apply 命令的 proposedAtMs 水位 */
    public long lastProposedAtMs() {
        return lastProposedAtMs;
    }

    /** @return 最近 apply 的 appliedIndex */
    public long appliedIndex() {
        return appliedIndex;
    }

    /**
     * 取某服务下的全部持久实例（按实例键排序的不可变映射）。
     *
     * @param serviceKey 服务键
     * @return 该服务的持久实例映射（可能为空）
     */
    public Map<CpInstanceKey, PersistentInstance> persistentInstancesOf(CpServiceKey serviceKey) {
        TreeMap<CpInstanceKey, PersistentInstance> result = new TreeMap<CpInstanceKey, PersistentInstance>();
        for (Map.Entry<CpInstanceKey, PersistentInstance> entry : persistentInstances.entrySet()) {
            if (entry.getKey().serviceKey().equals(serviceKey)) {
                result.put(entry.getKey(), entry.getValue());
            }
        }
        return Collections.unmodifiableMap(result);
    }

    /**
     * 取某服务策略。
     *
     * @param serviceKey 服务键
     * @return 策略可选值
     */
    public Optional<ServicePolicy> servicePolicy(CpServiceKey serviceKey) {
        return Optional.ofNullable(servicePolicies.get(serviceKey));
    }

    /**
     * 取命名空间配置。
     *
     * @param namespace 命名空间
     * @return 配置可选值
     */
    public Optional<NamespaceConfig> namespaceConfig(String namespace) {
        return Optional.ofNullable(namespaces.get(namespace));
    }

    /**
     * 解析服务适用的配额策略：优先匹配服务级配置，缺失时回退命名空间通配配置（{@code *}）。
     *
     * @param namespace   命名空间
     * @param serviceName 服务名
     * @return 配额策略可选值
     */
    public Optional<QuotaPolicy> resolveQuotaPolicy(String namespace, String serviceName) {
        QuotaPolicy exact = quotaPolicies.get(QuotaPolicy.keyOf(namespace, serviceName));
        if (exact != null) {
            return Optional.of(exact);
        }
        return Optional.ofNullable(quotaPolicies.get(QuotaPolicy.keyOf(namespace, "*")));
    }

    /** 拷贝为有序只读 TreeMap，消除外部可变引用并固定遍历顺序。 */
    private static <K extends Comparable<? super K>, V> Map<K, V> immutableCopy(Map<K, V> source) {
        return Collections.unmodifiableMap(new TreeMap<K, V>(source));
    }
}
