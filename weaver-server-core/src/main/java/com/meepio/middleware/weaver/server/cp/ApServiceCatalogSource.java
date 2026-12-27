package com.meepio.middleware.weaver.server.cp;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceCatalogSource;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceRef;

import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * 基于本地 {@link ApEngine} 的服务目录数据源适配器。
 *
 * <p>职责：把 AP 侧的 {@link ServiceKey} 与 per-service {@code apRev} 适配为 CP 服务目录
 * （{@code ListServices}）使用的 {@link ServiceRef} 视图，使服务目录能合并 AP 活跃服务与 CP 投影服务。</p>
 *
 * <p>口径对齐：AP {@code ServiceKey} 与 {@link ServiceRef} 都要求 cluster 非空且默认 {@code "default"}，
 * 两侧字段一一对应，无需额外归一化。</p>
 *
 * <p>线程安全：无可变状态；{@link ApEngine#serviceKeys()} 与 {@link ApEngine#apRev(ServiceKey)}
 * 均为线程安全读取。</p>
 */
public final class ApServiceCatalogSource implements ServiceCatalogSource {
    /** 本地 AP 状态机门面。 */
    private final ApEngine engine;

    /**
     * 构造 AP 服务目录适配器。
     *
     * @param engine 本地 AP 状态机门面，不能为空
     */
    public ApServiceCatalogSource(ApEngine engine) {
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    /**
     * 返回 AP 侧当前全部服务引用（只读、按 {@link ServiceRef} 全序排序）。
     *
     * @return 不可变服务引用集合，可为空集
     */
    @Override
    public Set<ServiceRef> serviceRefs() {
        TreeSet<ServiceRef> refs = new TreeSet<ServiceRef>();
        for (ServiceKey key : engine.serviceKeys()) {
            refs.add(ServiceRef.of(key.namespace(), key.serviceName(), key.cluster()));
        }
        return Collections.unmodifiableSet(refs);
    }

    /**
     * 查询指定服务的 AP 本地版本号。
     *
     * @param ref 服务引用，不能为空
     * @return AP 版本；服务不存在时返回 0
     */
    @Override
    public long apRev(ServiceRef ref) {
        Objects.requireNonNull(ref, "ref");
        return engine.apRev(ServiceKey.of(ref.namespace(), ref.serviceName(), ref.cluster()));
    }
}
