package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.push.view.ClientInstanceView;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.ap.push.view.ClientSnapshotAssembler;
import com.meepio.middleware.weaver.ap.bridge.CpServiceKeyAdapter;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.query.ServiceQuery;
import com.meepio.middleware.weaver.server.admin.service.ServiceCatalogPort;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * 服务目录只读端口适配器：合并 AP 服务集合与 CP 服务投影并输出管理摘要视图。
 *
 * <p>实现要点：</p>
 * <ul>
 *   <li><b>只读无副作用</b>：仅对 {@link ApEngine#serviceKeys()} 中已存在的服务抓取内部快照，
 *       不会因为管理查询而创建 AP 服务状态；</li>
 *   <li><b>AP/CP 并集去重</b>：CP 空 cluster 与 AP {@code "default"} 视为同一服务，
 *       对外统一展示为 {@code default}，与服务实例合并视图口径一致；</li>
 *   <li><b>计数口径</b>：实例数/健康数取 AP+CP 合并后业务视图（与 SDK 所见一致），
 *       墓碑数与来源节点数取 AP 内部账本，版本号取 {@code (apRev, cpRev)}；</li>
 *   <li><b>稳定排序与分页</b>：按 {@code namespace → serviceName → cluster} 稳定排序后切页，
 *       列表接口不会一次返回全量数据。</li>
 * </ul>
 *
 * <p>线程安全：无内部可变状态；AP 引擎、CP 状态供应器与时钟均要求线程安全。</p>
 *
 * @since 0.1.0
 */
public final class AdminServiceCatalogAdapter implements ServiceCatalogPort {
    /** 本地 AP 引擎（只读查询内部快照与版本）。 */
    private final ApEngine engine;
    /** CP 视图状态供应器；未启用 CP 时为 null。 */
    private final Supplier<CpViewState> cpStateSupplier;
    /** 注入时钟（摘要视图采集时间）。 */
    private final Clock clock;

    /**
     * 构造服务目录适配器。
     *
     * @param engine          AP 引擎，不能为空
     * @param cpStateSupplier CP 不可变视图状态供应器，可为 null（表示未启用 CP）
     * @param clock           注入时钟，不能为空
     */
    public AdminServiceCatalogAdapter(ApEngine engine, Supplier<CpViewState> cpStateSupplier, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.cpStateSupplier = cpStateSupplier;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 按条件分页查询服务目录。
     *
     * <p>执行流程：</p>
     * <ol>
     *   <li>获取 AP 已存在服务键快照；</li>
     *   <li>读取 CP 不可变视图状态，把所有 CP 服务键归一为 AP 语义键并入有序集合（自动去重）；</li>
     *   <li>按 namespace 精确过滤、serviceName 前缀过滤（由有序集合天然保持稳定顺序）；</li>
     *   <li>为每个命中服务生成摘要视图；</li>
     *   <li>对排序后的列表做内存分页切片。</li>
     * </ol>
     *
     * @param query 查询条件，不能为空
     * @return 当前页服务摘要，永不为 null
     */
    @Override
    public PageResult<ServiceSummary> list(ServiceQuery query) {
        Objects.requireNonNull(query, "query");
        long nowMs = clock.currentTimeMillis();
        Set<ServiceKey> apKeys = engine.serviceKeys();
        TreeSet<ServiceKey> allKeys = new TreeSet<ServiceKey>();
        allKeys.addAll(apKeys);
        CpViewState cpState = cpStateSupplier == null ? null : cpStateSupplier.get();
        if (cpState != null) {
            // CP 服务键归一为 AP 语义键：CP 空 cluster -> "default"，与 AP 服务自然去重。
            // 空投影墓碑仅用于维持 cpRev 单调，不算有效 CP 服务，避免已删除服务重新出现在目录。
            for (java.util.Map.Entry<CpServiceKey, com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection> entry
                    : cpState.services().entrySet()) {
                if (!entry.getValue().hasVisibleData()) {
                    continue;
                }
                allKeys.add(CpServiceKeyAdapter.toApKey(entry.getKey()));
            }
        }
        List<ServiceSummary> matched = new ArrayList<ServiceSummary>();
        for (ServiceKey key : allKeys) {
            if (!query.namespace().isEmpty() && !query.namespace().equals(key.namespace())) {
                continue;
            }
            if (!query.group().isEmpty() && !query.group().equals(key.group())) {
                continue;
            }
            if (!query.prefix().isEmpty() && !key.serviceName().startsWith(query.prefix())) {
                continue;
            }
            matched.add(summarize(key, apKeys.contains(key), nowMs));
        }
        return PageResult.slice(matched, query.page());
    }

    /**
     * 查询单个服务摘要。
     *
     * <p>服务存在性按 AP 与 CP 并集判断：仅 CP 持久实例存在的服务同样可达；
     * 两侧都不存在时返回 {@code null}，由 HTTP 层映射为 404。</p>
     *
     * @param service 服务标识，不能为空
     * @return 服务摘要；不存在时返回 null
     */
    @Override
    public ServiceSummary describe(ServiceId service) {
        Objects.requireNonNull(service, "service");
        ServiceKey key = AdminSnapshotSupport.toServiceKey(service);
        Set<ServiceKey> apKeys = engine.serviceKeys();
        boolean apExists = apKeys.contains(key);
        boolean cpExists = AdminSnapshotSupport.cpContains(cpStateSupplier, key);
        if (!apExists && !cpExists) {
            return null;
        }
        return summarize(key, apExists, clock.currentTimeMillis());
    }

    /**
     * 生成单个服务的摘要视图。
     *
     * <p>局部流程：抓取（或构造空）AP 内部快照 → 查找 CP 服务投影 → 复用
     * {@link ClientSnapshotAssembler} 生成业务合并视图 → 统计健康分桶、墓碑数与来源节点数。</p>
     *
     * @param key        服务键
     * @param apExists   调用时刻 AP 中是否存在该服务
     * @param capturedAtMs 采集时间
     * @return 服务摘要
     */
    private ServiceSummary summarize(ServiceKey key, boolean apExists, long capturedAtMs) {
        InternalApSnapshot internal = apExists
                ? engine.captureInternalSnapshot(key)
                : AdminSnapshotSupport.emptySnapshot(key, capturedAtMs);
        CpServiceProjection cpProjection = AdminSnapshotSupport.lookupProjection(cpStateSupplier, key);
        long cpRev = cpProjection == null ? 0L : cpProjection.cpRev();
        ClientServiceSnapshot merged = ClientSnapshotAssembler.assemble(internal, cpRev, cpProjection);

        long healthyCount = 0L;
        long unhealthyCount = 0L;
        long unknownCount = 0L;
        for (ClientInstanceView instance : merged.instances()) {
            HealthStatus health = instance.health();
            if (health == HealthStatus.HEALTHY) {
                healthyCount++;
            } else if (health == HealthStatus.UNHEALTHY) {
                unhealthyCount++;
            } else {
                // 未知健康态（含异常 null）归入 unknown，保证三个分桶之和始终等于实例总数。
                unknownCount++;
            }
        }

        long tombstoneCount = 0L;
        Set<String> sources = new HashSet<String>();
        for (InstanceRecord record : internal.records().values()) {
            if (record.deleted()) {
                tombstoneCount++;
                continue;
            }
            String sourceNodeId = record.sourceNodeId();
            if (sourceNodeId != null && !sourceNodeId.isEmpty()) {
                sources.add(sourceNodeId);
            }
        }
        return ServiceSummary.builder()
                .service(AdminSnapshotSupport.toServiceId(key))
                .apRev(internal.apRev())
                .cpRev(cpRev)
                .instanceCount(merged.instances().size())
                .healthyCount(healthyCount)
                .unhealthyCount(unhealthyCount)
                .unknownCount(unknownCount)
                .tombstoneCount(tombstoneCount)
                .sourceCount(sources.size())
                .build();
    }
}
