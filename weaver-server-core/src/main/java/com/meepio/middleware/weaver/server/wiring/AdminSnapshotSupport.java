package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.bridge.CpServiceKeyAdapter;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * 管理面适配层的只读快照与键映射辅助工具。
 *
 * <p>所有方法都遵守同一条红线：<strong>管理查询不得创建 AP 服务状态、不得修改 CP 投影</strong>。
 * {@link ApEngine#captureInternalSnapshot(ServiceKey)} 内部在服务状态不存在时会懒创建状态，
 * 因此本类统一先通过 {@link ApEngine#serviceKeys()} 判断服务是否存在，只对已存在的服务抓取快照；
 * 不存在时返回一个只读的空快照对象。</p>
 *
 * <p>本类位于组合根 wiring 包内，仅服务于管理端口适配器，不对外暴露领域对象转换语义。</p>
 *
 * <p>线程安全：无状态工具类，所有方法可并发调用。</p>
 *
 * @since 0.1.0
 */
final class AdminSnapshotSupport {
    /** AP 侧默认集群名：CP 侧的空 cluster 与管理面 {@code "default"} 的统一口径。 */
    private static final String DEFAULT_CLUSTER = "default";

    /** 工具类，禁止实例化。 */
    private AdminSnapshotSupport() {
    }

    /**
     * 构造指定服务的空 AP 内部快照（apRev=0、无记录/健康 overlay/anchor）。
     *
     * <p>用于「仅 CP 存在」或「服务不存在」的只读投影，避免为查询创建 AP 状态。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @param capturedAtMs 快照构造时间（注入时钟毫秒）
     * @return 空内部快照
     */
    static InternalApSnapshot emptySnapshot(ServiceKey serviceKey, long capturedAtMs) {
        Objects.requireNonNull(serviceKey, "serviceKey");
        return new InternalApSnapshot(serviceKey, 0L,
                PersistentMap.<InstanceKey, InstanceRecord>empty(),
                PersistentMap.<HealthKey, HealthRecord>empty(),
                PersistentMap.<String, SourceAnchor>empty(),
                capturedAtMs);
    }

    /**
     * 在确认服务存在的前提下抓取 AP 内部快照，避免只读查询触发懒创建。
     *
     * @param engine           AP 引擎，不能为空
     * @param existingKeys     调用方已获取的 {@link ApEngine#serviceKeys()} 快照，不能为空
     * @param serviceKey       目标服务，不能为空
     * @param capturedAtMs     空快照使用的采集时间
     * @return AP 内部快照或只读空快照，永不为 null
     */
    static InternalApSnapshot snapshotOrEmpty(ApEngine engine, java.util.Set<ServiceKey> existingKeys,
                                              ServiceKey serviceKey, long capturedAtMs) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(existingKeys, "existingKeys");
        Objects.requireNonNull(serviceKey, "serviceKey");
        if (existingKeys.contains(serviceKey)) {
            return engine.captureInternalSnapshot(serviceKey);
        }
        return emptySnapshot(serviceKey, capturedAtMs);
    }

    /**
     * 查找服务对应的 CP 服务投影；CP 未启用或投影不存在时返回 {@code null}。
     *
     * <p>匹配顺序与数据面 {@link CpServiceKeyAdapter#lookup} 保持一致：先精确匹配 AP cluster，
     * 再在 AP 默认集群 {@code "default"} 下回退匹配 CP 空 cluster。这里返回 {@code null} 而不是
     * {@link CpServiceProjection#empty(CpServiceKey)}，以便调用方区分「有 CP 投影但为空」与
     * 「完全没有 CP 数据」。</p>
     *
     * @param cpStateSupplier CP 视图状态供应器，可为 null（表示未启用 CP）
     * @param apKey           AP 语义服务键，不能为空
     * @return CP 服务投影；不存在时返回 null
     */
    static CpServiceProjection lookupProjection(Supplier<CpViewState> cpStateSupplier, ServiceKey apKey) {
        Objects.requireNonNull(apKey, "apKey");
        if (cpStateSupplier == null) {
            return null;
        }
        CpViewState state = cpStateSupplier.get();
        if (state == null) {
            return null;
        }
        CpServiceKey exact = CpServiceKey.of(apKey.namespace(), apKey.serviceName(), apKey.cluster());
        CpServiceProjection exactProjection = state.services().get(exact);
        if (exactProjection != null) {
            return exactProjection;
        }
        if (DEFAULT_CLUSTER.equals(apKey.cluster())) {
            CpServiceKey fallback = CpServiceKey.of(apKey.namespace(), apKey.serviceName(), "");
            return state.services().get(fallback);
        }
        return null;
    }

    /**
     * 判断 CP 投影中是否存在该服务。
     *
     * @param cpStateSupplier CP 视图状态供应器，可为 null
     * @param apKey           AP 语义服务键，不能为空
     * @return CP 投影存在返回 true
     */
    static boolean cpContains(Supplier<CpViewState> cpStateSupplier, ServiceKey apKey) {
        CpServiceProjection projection = lookupProjection(cpStateSupplier, apKey);
        // 空投影墓碑只保留 cpRev 供版本单调，不表示服务仍有 CP 数据。
        return projection != null && projection.hasVisibleData();
    }

    /**
     * 把 AP 服务键转换为管理面服务标识。
     *
     * @param key AP 服务键，不能为空
     * @return 管理面服务标识
     */
    static ServiceId toServiceId(ServiceKey key) {
        Objects.requireNonNull(key, "key");
        return ServiceId.of(key.namespace(), key.serviceName(), key.cluster());
    }

    /**
     * 把管理面服务标识转换为 AP 语义服务键（用于 AP 状态/同步协调器查询）。
     *
     * @param service 管理面服务标识，不能为空
     * @return AP 服务键
     */
    static ServiceKey toServiceKey(ServiceId service) {
        Objects.requireNonNull(service, "service");
        return ServiceKey.of(service.namespace(), service.serviceName(), service.cluster());
    }
}
