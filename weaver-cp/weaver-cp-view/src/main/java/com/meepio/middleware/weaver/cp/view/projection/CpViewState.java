package com.meepio.middleware.weaver.cp.view.projection;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * CP 投影缓存的不可变整体视图状态（一次状态机 apply 后的完整只读快照引用）。
 *
 * <p>所有 Map 均为有序只读拷贝；读取方拿到引用后可无锁遍历，
 * 后续 apply 通过整体替换引用发布新状态，保证读路径不阻塞写路径。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpViewState {
    /** 最近应用的 Raft appliedIndex（全局单调）。 */
    private final long appliedIndex;
    /** 按服务维护的 CP 投影（按服务键排序）。 */
    private final Map<CpServiceKey, CpServiceProjection> services;
    /** 命名空间配置（按名称排序）。 */
    private final Map<String, NamespaceConfig> namespaces;
    /** ACL 条目（按条目标识排序）。 */
    private final Map<String, AclEntry> aclEntries;
    /** 配额策略（按配额键排序）。 */
    private final Map<String, QuotaPolicy> quotaPolicies;
    /** 服务级探测策略（按服务键排序；服务端内部消费，不下发客户端视图）。 */
    private final Map<CpServiceKey, ServiceProbePolicy> probePolicies;

    /**
     * 构造不可变视图状态。
     *
     * @param appliedIndex  最近应用的 appliedIndex
     * @param services      服务投影映射
     * @param namespaces    命名空间映射
     * @param aclEntries    ACL 条目映射
     * @param quotaPolicies 配额策略映射
     */
    public CpViewState(long appliedIndex, Map<CpServiceKey, CpServiceProjection> services,
                       Map<String, NamespaceConfig> namespaces, Map<String, AclEntry> aclEntries,
                       Map<String, QuotaPolicy> quotaPolicies) {
        this(appliedIndex, services, namespaces, aclEntries, quotaPolicies,
                new TreeMap<CpServiceKey, ServiceProbePolicy>());
    }

    /**
     * 构造包含服务级探测策略的不可变视图状态。
     *
     * @param appliedIndex  最近应用的 appliedIndex
     * @param services      服务投影映射
     * @param namespaces    命名空间映射
     * @param aclEntries    ACL 条目映射
     * @param quotaPolicies 配额策略映射
     * @param probePolicies 服务级探测策略映射
     */
    public CpViewState(long appliedIndex, Map<CpServiceKey, CpServiceProjection> services,
                       Map<String, NamespaceConfig> namespaces, Map<String, AclEntry> aclEntries,
                       Map<String, QuotaPolicy> quotaPolicies,
                       Map<CpServiceKey, ServiceProbePolicy> probePolicies) {
        this.appliedIndex = appliedIndex;
        this.services = immutableCopy(Objects.requireNonNull(services, "services"));
        this.namespaces = immutableCopy(Objects.requireNonNull(namespaces, "namespaces"));
        this.aclEntries = immutableCopy(Objects.requireNonNull(aclEntries, "aclEntries"));
        this.quotaPolicies = immutableCopy(Objects.requireNonNull(quotaPolicies, "quotaPolicies"));
        this.probePolicies = immutableCopy(Objects.requireNonNull(probePolicies, "probePolicies"));
    }

    /**
     * 空视图状态（appliedIndex=0，全部映射为空）。
     *
     * @return 空状态
     */
    public static CpViewState empty() {
        return new CpViewState(0L, new TreeMap<CpServiceKey, CpServiceProjection>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<CpServiceKey, ServiceProbePolicy>());
    }

    /** @return 最近应用的 appliedIndex */
    public long appliedIndex() {
        return appliedIndex;
    }

    /** @return 服务投影有序只读映射 */
    public Map<CpServiceKey, CpServiceProjection> services() {
        return services;
    }

    /**
     * 取某服务投影；不存在时返回 {@link CpServiceProjection#empty(CpServiceKey)}。
     *
     * @param serviceKey 服务键，不能为空
     * @return 服务投影（不为 null）
     */
    public CpServiceProjection projection(CpServiceKey serviceKey) {
        Objects.requireNonNull(serviceKey, "serviceKey");
        CpServiceProjection projection = services.get(serviceKey);
        return projection == null ? CpServiceProjection.empty(serviceKey) : projection;
    }

    /** @return 命名空间有序只读映射 */
    public Map<String, NamespaceConfig> namespaces() {
        return namespaces;
    }

    /** @return ACL 条目有序只读映射 */
    public Map<String, AclEntry> aclEntries() {
        return aclEntries;
    }

    /** @return 配额策略有序只读映射 */
    public Map<String, QuotaPolicy> quotaPolicies() {
        return quotaPolicies;
    }

    /** @return 服务级探测策略有序只读映射 */
    public Map<CpServiceKey, ServiceProbePolicy> probePolicies() {
        return probePolicies;
    }

    /** 有序只读拷贝，防止外部修改内部状态。 */
    private static <K extends Comparable<? super K>, V> Map<K, V> immutableCopy(Map<K, V> source) {
        return Collections.unmodifiableMap(new TreeMap<K, V>(source));
    }
}
