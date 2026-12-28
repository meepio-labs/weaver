package com.meepio.middleware.weaver.cp.view.projection;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * 单服务的 CP 投影（只读、不可变），供 AP+CP 合并视图与 CP 查询使用。
 *
 * <p>{@code cpRev} 是“该服务 CP 投影最近一次发生变更时的 Raft appliedIndex”：
 * 只有影响本服务的 CP 写才推进它，无关服务的写入不推进、不重建本投影，
 * 从而避免无关 CP 写造成伪更新与推送放大。</p>
 *
 * <p>线程安全：不可变；实例 Map 有序且只读。</p>
 */
public final class CpServiceProjection {
    /** 服务键，不能为空。 */
    private final CpServiceKey serviceKey;
    /** 本服务 CP 投影版本（Raft appliedIndex，0 表示尚无变更）。 */
    private final long cpRev;
    /** 本服务下的持久实例（按实例键排序的只读映射）。 */
    private final Map<CpInstanceKey, PersistentInstance> persistentInstances;
    /** 服务策略，可为 null（未配置）。 */
    private final ServicePolicy servicePolicy;
    /** 所属命名空间配置，可为 null（未显式创建命名空间）。 */
    private final NamespaceConfig namespaceConfig;
    /** 解析后的配额策略，可为 null（未配置）。 */
    private final QuotaPolicy quotaPolicy;

    private CpServiceProjection(CpServiceKey serviceKey, long cpRev,
                                Map<CpInstanceKey, PersistentInstance> persistentInstances,
                                ServicePolicy servicePolicy, NamespaceConfig namespaceConfig,
                                QuotaPolicy quotaPolicy) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.cpRev = cpRev;
        TreeMap<CpInstanceKey, PersistentInstance> copy = new TreeMap<CpInstanceKey, PersistentInstance>();
        if (persistentInstances != null) {
            copy.putAll(persistentInstances);
        }
        this.persistentInstances = Collections.unmodifiableMap(copy);
        this.servicePolicy = servicePolicy;
        this.namespaceConfig = namespaceConfig;
        this.quotaPolicy = quotaPolicy;
    }

    /**
     * 构造服务投影。
     *
     * @param serviceKey          服务键，不能为空
     * @param cpRev               本服务 CP 版本（appliedIndex）
     * @param persistentInstances 该服务的持久实例，可为 null
     * @param servicePolicy       服务策略，可为 null
     * @param namespaceConfig     命名空间配置，可为 null
     * @param quotaPolicy         配额策略，可为 null
     * @return 不可变服务投影
     */
    public static CpServiceProjection of(CpServiceKey serviceKey, long cpRev,
                                         Map<CpInstanceKey, PersistentInstance> persistentInstances,
                                         ServicePolicy servicePolicy, NamespaceConfig namespaceConfig,
                                         QuotaPolicy quotaPolicy) {
        return new CpServiceProjection(serviceKey, cpRev, persistentInstances, servicePolicy, namespaceConfig,
                quotaPolicy);
    }

    /**
     * 空投影（服务尚无任何 CP 数据时使用）。
     *
     * @param serviceKey 服务键
     * @return cpRev=0 的空投影
     */
    public static CpServiceProjection empty(CpServiceKey serviceKey) {
        return new CpServiceProjection(serviceKey, 0L, null, null, null, null);
    }

    /**
     * 空投影墓碑：服务原有 CP 数据已全部删除，但保留删除发生时的 cpRev。
     *
     * <p>用于维持 per-service cpRev 单调性：若删除最后一个持久实例后直接移除投影并让
     * lookup 回落到 cpRev=0，客户端按 {@code (apRev, cpRev)} 字典序比较时会误判为旧版本，
     * 从而丢弃删除后的快照，导致消费者长期看到已删除实例。目录查询通过
     * {@link #hasVisibleData()} 过滤空投影墓碑，不会暴露已删除服务。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @param cpRev      删除发生时的 cpRev（Raft appliedIndex），必须非负
     * @return cpRev 非零的空投影墓碑
     * @throws IllegalArgumentException cpRev 为负数时
     */
    public static CpServiceProjection tombstone(CpServiceKey serviceKey, long cpRev) {
        if (cpRev < 0L) {
            throw new IllegalArgumentException("cpRev must not be negative: " + cpRev);
        }
        return new CpServiceProjection(serviceKey, cpRev, null, null, null, null);
    }

    /** @return 服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 本服务 CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 持久实例有序只读映射 */
    public Map<CpInstanceKey, PersistentInstance> persistentInstances() {
        return persistentInstances;
    }

    /** @return 服务策略可选值 */
    public Optional<ServicePolicy> servicePolicy() {
        return Optional.ofNullable(servicePolicy);
    }

    /** @return 命名空间配置可选值 */
    public Optional<NamespaceConfig> namespaceConfig() {
        return Optional.ofNullable(namespaceConfig);
    }

    /** @return 配额策略可选值 */
    public Optional<QuotaPolicy> quotaPolicy() {
        return Optional.ofNullable(quotaPolicy);
    }

    /**
     * 是否存在客户端可见的 CP 数据：至少有一个持久实例或存在服务策略。
     *
     * <p>空投影墓碑（仅保留 cpRev 用于版本单调）返回 false；服务目录与管理目录据此过滤，
     * 避免已删除服务重新出现。</p>
     *
     * @return 有可见 CP 数据返回 true
     */
    public boolean hasVisibleData() {
        return !persistentInstances.isEmpty() || servicePolicy != null;
    }

    /** @return 生效默认权重：有服务策略取策略值，否则 0（表示未显式配置） */
    public int defaultWeight() {
        return servicePolicy == null ? 0 : servicePolicy.defaultWeight();
    }
}
