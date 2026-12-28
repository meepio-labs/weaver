package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthConvergence;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.push.view.ClientInstanceView;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.ap.push.view.ClientSnapshotAssembler;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.instance.InstanceQueryPort;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.query.InstanceQuery;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 实例查询只读端口适配器：把本地 AP 账本与 CP 持久实例投影为管理面实例视图。
 *
 * <p>两种视图模式严格分离（设计 §12.4）：</p>
 * <ul>
 *   <li>{@link InstanceViewMode#CLIENT_MERGED}：复用 {@link ClientSnapshotAssembler} 的客户端合并口径，
 *       过滤 AP 墓碑、按端点合并 CP 持久实例、使用 CP 策略权重/启用位与 AP 健康 overlay；
 *       不填写任何内部调试字段；</li>
 *   <li>{@link InstanceViewMode#INTERNAL_DEBUG}：只读投影 AP 内部账本（含墓碑与健康 overlay 证据），
 *       不叠加 CP 策略权重，按 {@code includeTombstones} 决定是否输出墓碑记录。</li>
 * </ul>
 *
 * <p>只读约束：查询前先检查 {@link ApEngine#serviceKeys()}，只对已存在的服务抓取内部快照，
 * 防止只读管理查询触发 AP 服务状态懒创建。所有列表按 {@code host → port} 稳定排序后分页。</p>
 *
 * <p>线程安全：无内部可变状态，可被管理 HTTP 线程池并发调用。</p>
 *
 * @since 0.1.0
 */
public final class AdminInstanceQueryAdapter implements InstanceQueryPort {
    /** 实例列表稳定顺序：host 字典序、port 升序（host+port 为实例自然唯一键）。 */
    private static final Comparator<InstanceView> HOST_PORT_ORDER = new Comparator<InstanceView>() {
        @Override
        public int compare(InstanceView left, InstanceView right) {
            int cmp = left.host().compareTo(right.host());
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(left.port(), right.port());
        }
    };

    /** 本地 AP 引擎。 */
    private final ApEngine engine;
    /** CP 视图状态供应器；未启用 CP 时为 null。 */
    private final Supplier<CpViewState> cpStateSupplier;
    /** 注入时钟（视图采集时间）。 */
    private final Clock clock;

    /**
     * 构造实例查询适配器。
     *
     * @param engine          AP 引擎，不能为空
     * @param cpStateSupplier CP 不可变视图状态供应器，可为 null（表示未启用 CP）
     * @param clock           注入时钟，不能为空
     */
    public AdminInstanceQueryAdapter(ApEngine engine, Supplier<CpViewState> cpStateSupplier, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.cpStateSupplier = cpStateSupplier;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 分页查询服务实例。
     *
     * @param query 查询条件（服务、是否含墓碑、分页），不能为空
     * @param mode  视图模式，不能为空
     * @return 当前页实例视图
     */
    @Override
    public PageResult<InstanceView> list(InstanceQuery query, InstanceViewMode mode) {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(mode, "mode");
        long nowMs = clock.currentTimeMillis();
        ServiceKey key = ServiceKey.of(query.namespace(), query.group(), query.serviceName());
        String clusterFilter = query.clusterFilter();
        if (mode == InstanceViewMode.CLIENT_MERGED) {
            // 合并视图语义：墓碑永远不输出（即使调用方误传 includeTombstones，也由装配器统一过滤）。
            return PageResult.slice(mergedViews(key, clusterFilter, nowMs), query.page());
        }
        return PageResult.slice(internalViews(key, clusterFilter, query.includeTombstones(), nowMs), query.page());
    }

    /**
     * 查询单个实例视图。
     *
     * <p>合并视图按端点查找 CP-only 持久实例同样可见；内部调试视图只查 AP 账本，
     * 因此仅 CP 存在的实例在内部视图下返回 {@code null}。内部调试视图查询单个实例时
     * 默认返回墓碑记录（调用方已显式进入调试视图）。</p>
     *
     * @param service 服务标识，不能为空
     * @param host    实例主机，不能为空
     * @param port    实例端口，1..65535
     * @param mode    视图模式，不能为空
     * @return 实例视图；不存在时返回 null
     */
    @Override
    public InstanceView describe(ServiceId service, String host, int port, InstanceViewMode mode) {
        Objects.requireNonNull(service, "service");
        Objects.requireNonNull(mode, "mode");
        if (host == null || host.trim().isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port must be between 1 and 65535: " + port);
        }
        String normalizedHost = host.trim();
        ServiceKey key = AdminSnapshotSupport.toServiceKey(service);
        long nowMs = clock.currentTimeMillis();
        if (mode == InstanceViewMode.CLIENT_MERGED) {
            for (InstanceView view : mergedViews(key, "", nowMs)) {
                if (normalizedHost.equals(view.host()) && port == view.port()) {
                    return view;
                }
            }
            return null;
        }
        Set<ServiceKey> apKeys = engine.serviceKeys();
        if (!apKeys.contains(key)) {
            return null;
        }
        InternalApSnapshot internal = engine.captureInternalSnapshot(key);
        InstanceRecord record = internal.records().get(InstanceKey.of(key, normalizedHost, port));
        if (record == null) {
            return null;
        }
        Map<InstanceKey, HealthRecord> healthWinners = healthWinners(internal);
        return toInternalView(key, internal, record, healthWinners.get(record.key()), cpRevOf(key), nowMs);
    }

    /**
     * 构造业务合并视图列表（与 SDK 收到视图同口径）。
     *
     * @param key   服务键
     * @param nowMs 采集时间
     * @return 按 host/port 排序的实例视图列表
     */
    private List<InstanceView> mergedViews(ServiceKey key, String clusterFilter, long nowMs) {
        Set<ServiceKey> apKeys = engine.serviceKeys();
        InternalApSnapshot internal = AdminSnapshotSupport.snapshotOrEmpty(engine, apKeys, key, nowMs);
        CpServiceProjection cpProjection = AdminSnapshotSupport.lookupProjection(cpStateSupplier, key);
        long cpRev = cpProjection == null ? 0L : cpProjection.cpRev();
        ClientServiceSnapshot merged = ClientSnapshotAssembler.assemble(internal, cpRev, cpProjection, clusterFilter);
        List<InstanceView> views = new ArrayList<InstanceView>(merged.instances().size());
        for (ClientInstanceView instance : merged.instances()) {
            views.add(toMergedView(key, internal, merged, instance, nowMs));
        }
        Collections.sort(views, HOST_PORT_ORDER);
        return views;
    }

    /**
     * 把客户端合并实例转换为管理面合并视图：只填业务可见字段，内部字段保持空/零值。
     *
     * @param key       服务键
     * @param internal  AP 内部快照（仅用于取存活 AP 记录的创建时间）
     * @param merged    合并后的服务快照（提供 AP/CP 二元组版本）
     * @param instance  客户端合并实例视图
     * @param nowMs     采集时间
     * @return 管理面实例视图
     */
    private static InstanceView toMergedView(ServiceKey key, InternalApSnapshot internal,
                                             ClientServiceSnapshot merged, ClientInstanceView instance,
                                             long nowMs) {
        InstanceRecord apRecord = internal.records().get(instance.key());
        long createdAtMs = apRecord != null && !apRecord.deleted() ? apRecord.createdAtMs() : 0L;
        HealthStatus health = instance.health() == null ? HealthStatus.UNKNOWN : instance.health();
        return InstanceView.builder()
                .service(AdminSnapshotSupport.toServiceId(key))
                .host(instance.key().host())
                .port(instance.key().port())
                .instanceId(instance.instanceId())
                .durability(instance.durability() == null ? "" : instance.durability().name())
                .health(health.name())
                .weight(instance.weight())
                .enabled(instance.enabled())
                .ephemeralAlive(instance.ephemeralAlive())
                .apRev(merged.apRev())
                .cpRev(merged.cpRev())
                .metadata(instance.metadata())
                .protocol(instance.protocol())
                .zone(instance.zone())
                .region(instance.region())
                .version(instance.version())
                .cluster(instance.cluster())
                .createdAtMs(createdAtMs)
                // 合并视图不输出内部字段：来源节点、epoch/seq、会话、健康证据与墓碑字段均留空。
                .deleted(false)
                .deleteReason("")
                .viewMode(InstanceViewMode.CLIENT_MERGED.name())
                .capturedAtMs(nowMs)
                .build();
    }

    /**
     * 构造 AP 内部调试视图列表（只关注 AP 账本，不叠加 CP 策略）。
     *
     * @param key               服务键
     * @param includeTombstones 是否输出墓碑记录
     * @param nowMs             采集时间
     * @return 按 host/port 排序的实例视图列表
     */
    private List<InstanceView> internalViews(ServiceKey key, String clusterFilter, boolean includeTombstones,
                                             long nowMs) {
        Set<ServiceKey> apKeys = engine.serviceKeys();
        if (!apKeys.contains(key)) {
            return Collections.emptyList();
        }
        InternalApSnapshot internal = engine.captureInternalSnapshot(key);
        Map<InstanceKey, HealthRecord> healthWinners = healthWinners(internal);
        long cpRev = cpRevOf(key);
        List<InstanceView> views = new ArrayList<InstanceView>(internal.records().size());
        for (InstanceRecord record : internal.records().values()) {
            if (record.deleted() && !includeTombstones) {
                continue;
            }
            if (clusterFilter != null && !clusterFilter.isEmpty() && !clusterFilter.equals(record.cluster())) {
                continue;
            }
            views.add(toInternalView(key, internal, record, healthWinners.get(record.key()), cpRev, nowMs));
        }
        Collections.sort(views, HOST_PORT_ORDER);
        return views;
    }

    /**
     * 把 AP 账本记录转换为内部调试视图。
     *
     * @param key          服务键
     * @param internal     AP 内部快照
     * @param record       AP 账本记录（可能为墓碑）
     * @param healthWinner 该实例收敛后的健康 overlay 胜出记录，可为 null
     * @param cpRev        服务级 CP 版本（无 CP 投影为 0）
     * @param nowMs        采集时间
     * @return 内部调试实例视图
     */
    private static InstanceView toInternalView(ServiceKey key, InternalApSnapshot internal,
                                               InstanceRecord record, HealthRecord healthWinner,
                                               long cpRev, long nowMs) {
        boolean deleted = record.deleted();
        HealthStatus health = healthWinner == null ? HealthStatus.HEALTHY : healthWinner.status();
        return InstanceView.builder()
                .service(AdminSnapshotSupport.toServiceId(key))
                .host(record.key().host())
                .port(record.key().port())
                .instanceId(record.instanceId())
                .sourceNodeId(record.sourceNodeId())
                .epoch(record.epoch())
                .seq(record.seq())
                .durability(record.durability() == null ? "" : record.durability().name())
                .health(health.name())
                // 内部视图不叠加 CP 策略，权重固定为 0；启用位按 AP 记录存活状态展示。
                .weight(0)
                .enabled(!deleted)
                .ephemeralAlive(!deleted && record.durability() == Durability.EPHEMERAL)
                .apRev(internal.apRev())
                .cpRev(cpRev)
                .sessionId(record.sessionId())
                .metadata(record.metadata())
                .protocol(record.protocol())
                .zone(record.zone())
                .region(record.region())
                .version(record.version())
                .cluster(record.cluster())
                .healthSourceNodeId(healthWinner == null ? "" : healthWinner.healthSourceNodeId())
                .healthProbeEpoch(healthWinner == null ? 0L : healthWinner.probeEpoch())
                .healthProbeSeq(healthWinner == null ? 0L : healthWinner.probeSeq())
                .createdAtMs(record.createdAtMs())
                .deleted(deleted)
                .deleteReason(deleted && record.deleteReason() != null ? record.deleteReason().name() : "")
                .viewMode(InstanceViewMode.INTERNAL_DEBUG.name())
                .capturedAtMs(nowMs)
                .build();
    }

    /**
     * 按实例键聚合并收敛健康 overlay：每个实例只保留 HLC/tie-break 规则下的胜出记录。
     *
     * @param internal AP 内部快照
     * @return 实例键 → 胜出健康记录
     */
    private static Map<InstanceKey, HealthRecord> healthWinners(InternalApSnapshot internal) {
        Map<InstanceKey, HealthRecord> winners = new HashMap<InstanceKey, HealthRecord>();
        for (HealthRecord record : internal.health().values()) {
            InstanceKey key = record.instanceKey();
            winners.put(key, HealthConvergence.winner(winners.get(key), record));
        }
        return winners;
    }

    /**
     * 查询服务级 CP 版本；未启用 CP 或投影不存在时返回 0。
     *
     * @param key 服务键
     * @return CP 版本
     */
    private long cpRevOf(ServiceKey key) {
        CpServiceProjection projection = AdminSnapshotSupport.lookupProjection(cpStateSupplier, key);
        return projection == null ? 0L : projection.cpRev();
    }
}
