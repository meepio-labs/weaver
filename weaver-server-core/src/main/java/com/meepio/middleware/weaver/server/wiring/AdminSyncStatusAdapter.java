package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 集群同步状态只读端口适配器：合并 AP source anchor 向量与同步协调器状态机快照。
 *
 * <p>合并口径（与 {@link SyncStatusView} 字段约定一致）：</p>
 * <ul>
 *   <li>{@code epoch/appliedSeq/prunedThroughSeq}：来自每个服务内部快照的 anchor 向量；
 *       anchor 缺失（例如仅有协调器待办状态）时对应字段为 0；</li>
 *   <li>{@code syncState/bufferedEvents/retries/lastError}：来自同步协调器按
 *       {@code (sourceNodeId, service)} 维护的状态机；协调器无记录时回落为默认 LIVE/0/0/空串；</li>
 *   <li>列表按 {@code (sourceNodeId, service)} 稳定排序后分页，保证跨次查询顺序一致。</li>
 * </ul>
 *
 * <p>只读约束：抓取 AP 内部快照前先检查 {@link ApEngine#serviceKeys()}，只对已存在服务抓取，
 * 不因管理查询创建 AP 服务状态。</p>
 *
 * <p>线程安全：无内部可变状态；协调器提供线程安全的状态拷贝。</p>
 *
 * @since 0.1.0
 */
public final class AdminSyncStatusAdapter implements SyncStatusPort {
    /** 本地 AP 引擎（anchor 向量来源）。 */
    private final ApEngine engine;
    /** 同步协调器（同步状态机快照来源）。 */
    private final ApSyncCoordinator coordinator;
    /** 注入时钟（视图采集时间）。 */
    private final Clock clock;

    /**
     * 构造同步状态适配器。
     *
     * @param engine      AP 引擎，不能为空
     * @param coordinator 同步协调器，不能为空
     * @param clock       注入时钟，不能为空
     */
    public AdminSyncStatusAdapter(ApEngine engine, ApSyncCoordinator coordinator, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 分页查询所有已观测同步流状态。
     *
     * <p>局部流程：</p>
     * <ol>
     *   <li>遍历协调器状态条目，按 {@code (source, service)} 建立可变合并中间态；</li>
     *   <li>遍历 AP 已存在服务快照的 anchor 向量，补齐或更新合并中间态；</li>
     *   <li>把有序合并中间态逐条转换为不可变 {@link SyncStatusView}；</li>
     *   <li>基于稳定顺序执行内存分页。</li>
     * </ol>
     *
     * @param page 分页参数，不能为空
     * @return 当前页同步状态
     */
    @Override
    public PageResult<SyncStatusView> list(PageRequest page) {
        Objects.requireNonNull(page, "page");
        long nowMs = clock.currentTimeMillis();
        TreeMap<FlowKey, FlowState> flows = new TreeMap<FlowKey, FlowState>();
        for (ApSyncCoordinator.StatusEntry entry : coordinator.statusEntries()) {
            FlowKey flowKey = new FlowKey(entry.sourceNodeId(), entry.serviceKey());
            FlowState state = flowOf(flows, flowKey);
            state.applyCoordinatorStatus(entry.status());
        }
        for (ServiceKey serviceKey : engine.serviceKeys()) {
            InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);
            for (SourceAnchor anchor : snapshot.anchors().values()) {
                FlowKey flowKey = new FlowKey(anchor.sourceNodeId(), serviceKey);
                FlowState state = flowOf(flows, flowKey);
                state.applyAnchor(anchor);
            }
        }
        List<SyncStatusView> views = new ArrayList<SyncStatusView>(flows.size());
        for (FlowState state : flows.values()) {
            views.add(state.toView(nowMs));
        }
        return PageResult.slice(views, page);
    }

    /**
     * 查询指定 source + service 的同步状态。
     *
     * <p>anchor 与协调器状态都不存在时返回 {@code null}（HTTP 404），避免输出一条不存在的
     * 伪 LIVE 记录。</p>
     *
     * @param sourceNodeId 源节点 ID，不能为空或空白
     * @param service      服务标识，不能为空
     * @return 同步状态视图；不存在时返回 null
     */
    @Override
    public SyncStatusView status(String sourceNodeId, ServiceId service) {
        if (sourceNodeId == null || sourceNodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("sourceNodeId must not be empty");
        }
        Objects.requireNonNull(service, "service");
        ServiceKey serviceKey = AdminSnapshotSupport.toServiceKey(service);
        SourceAnchor anchor = null;
        if (engine.serviceKeys().contains(serviceKey)) {
            InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);
            anchor = snapshot.anchors().get(sourceNodeId);
        }
        ApSyncCoordinator.SyncStatus status = coordinator.statusOrNull(sourceNodeId, serviceKey);
        if (anchor == null && status == null) {
            return null;
        }
        FlowState state = new FlowState(sourceNodeId, serviceKey);
        if (anchor != null) {
            state.applyAnchor(anchor);
        }
        if (status != null) {
            state.applyCoordinatorStatus(status);
        }
        return state.toView(clock.currentTimeMillis());
    }

    /** 从有序映射取已有合并中间态，不存在则创建并放入。 */
    private static FlowState flowOf(TreeMap<FlowKey, FlowState> flows, FlowKey key) {
        FlowState state = flows.get(key);
        if (state == null) {
            state = new FlowState(key.sourceNodeId, key.serviceKey);
            flows.put(key, state);
        }
        return state;
    }

    /**
     * 同步流复合键 {@code (sourceNodeId, serviceKey)}：实现稳定全序供列表排序。
     */
    private static final class FlowKey implements Comparable<FlowKey> {
        /** 源节点 ID。 */
        private final String sourceNodeId;
        /** 服务键。 */
        private final ServiceKey serviceKey;

        private FlowKey(String sourceNodeId, ServiceKey serviceKey) {
            this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
            this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        }

        @Override
        public int compareTo(FlowKey other) {
            int cmp = sourceNodeId.compareTo(other.sourceNodeId);
            if (cmp != 0) {
                return cmp;
            }
            return serviceKey.compareTo(other.serviceKey);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof FlowKey)) {
                return false;
            }
            FlowKey that = (FlowKey) o;
            return sourceNodeId.equals(that.sourceNodeId) && serviceKey.equals(that.serviceKey);
        }

        @Override
        public int hashCode() {
            return Objects.hash(sourceNodeId, serviceKey);
        }
    }

    /**
     * 合并中间态：承载一条同步流来自 anchor 与协调器两部分的字段，最终一次构造不可变视图。
     */
    private static final class FlowState {
        /** 源节点 ID。 */
        private final String sourceNodeId;
        /** 服务键。 */
        private final ServiceKey serviceKey;
        /** 源 epoch（来自 anchor）。 */
        private long epoch;
        /** 已应用 seq（来自 anchor）。 */
        private long appliedSeq;
        /** 源端截断水位（来自 anchor）。 */
        private long prunedThroughSeq;
        /** 同步状态名（来自协调器，默认 LIVE）。 */
        private String syncState = "LIVE";
        /** 缓冲事件数（来自协调器）。 */
        private int bufferedEvents;
        /** 重试次数（来自协调器）。 */
        private int retries;
        /** 最近错误（来自协调器）。 */
        private String lastError = "";

        private FlowState(String sourceNodeId, ServiceKey serviceKey) {
            this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
            this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        }

        /** 写入 anchor 水位字段（epoch/appliedSeq/prunedThroughSeq）。 */
        private void applyAnchor(SourceAnchor anchor) {
            this.epoch = anchor.epoch();
            this.appliedSeq = anchor.appliedSeq();
            this.prunedThroughSeq = anchor.prunedThroughSeq();
        }

        /** 写入协调器状态机字段（状态/缓冲/重试/错误）。 */
        private void applyCoordinatorStatus(ApSyncCoordinator.SyncStatus status) {
            this.syncState = status.state() == null ? "LIVE" : status.state().name();
            this.bufferedEvents = Math.max(0, status.bufferedEvents());
            this.retries = Math.max(0, status.retries());
            this.lastError = status.lastError() == null ? "" : status.lastError();
        }

        /** 转换为管理面不可变同步状态视图。 */
        private SyncStatusView toView(long capturedAtMs) {
            return SyncStatusView.builder()
                    .sourceNodeId(sourceNodeId)
                    .service(AdminSnapshotSupport.toServiceId(serviceKey))
                    .epoch(epoch)
                    .appliedSeq(appliedSeq)
                    .prunedThroughSeq(prunedThroughSeq)
                    .syncState(syncState)
                    .bufferedEvents(bufferedEvents)
                    .retries(retries)
                    .lastError(lastError)
                    .capturedAtMs(capturedAtMs)
                    .build();
        }
    }
}
