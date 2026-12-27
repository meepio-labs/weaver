package com.meepio.middleware.weaver.cp.view.api;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * {@link CpViewReader} 的默认实现：包装 {@link CpProjectionCache}，每次读取都基于当前 volatile 状态引用，
 * 保证同一方法调用内的一致性（避免多次读取 volatile 字段拿到不同版本）。
 */
public final class CpProjectionView implements CpViewReader {
    /** 投影缓存数据源，不能为空。 */
    private final CpProjectionCache cache;

    /**
     * 构造只读视图。
     *
     * @param cache 投影缓存，不能为空
     */
    public CpProjectionView(CpProjectionCache cache) {
        this.cache = Objects.requireNonNull(cache, "cache");
    }

    @Override
    public CpViewState state() {
        return cache.state();
    }

    @Override
    public long appliedIndex() {
        return cache.appliedIndex();
    }

    @Override
    public CpServiceProjection serviceProjection(CpServiceKey serviceKey) {
        return state().projection(Objects.requireNonNull(serviceKey, "serviceKey"));
    }

    @Override
    public long serviceCpRev(CpServiceKey serviceKey) {
        return serviceProjection(serviceKey).cpRev();
    }

    @Override
    public Map<CpInstanceKey, PersistentInstance> persistentInstances(CpServiceKey serviceKey) {
        return serviceProjection(serviceKey).persistentInstances();
    }

    @Override
    public Optional<ServicePolicy> servicePolicy(CpServiceKey serviceKey) {
        return serviceProjection(serviceKey).servicePolicy();
    }

    @Override
    public Optional<NamespaceConfig> namespaceConfig(String namespace) {
        return Optional.ofNullable(state().namespaces().get(Objects.requireNonNull(namespace, "namespace")));
    }

    @Override
    public Collection<AclEntry> aclEntries() {
        return state().aclEntries().values();
    }

    @Override
    public Optional<QuotaPolicy> quotaPolicy(String namespace, String serviceName) {
        String exactKey = QuotaPolicy.keyOf(namespace, serviceName);
        QuotaPolicy exact = state().quotaPolicies().get(exactKey);
        if (exact != null) {
            return Optional.of(exact);
        }
        return Optional.ofNullable(state().quotaPolicies().get(QuotaPolicy.keyOf(namespace, "*")));
    }
}
