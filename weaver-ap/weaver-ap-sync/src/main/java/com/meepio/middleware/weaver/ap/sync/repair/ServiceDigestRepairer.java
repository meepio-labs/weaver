package com.meepio.middleware.weaver.ap.sync.repair;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.ap.sync.digest.ServiceDigestCalculator;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;

import java.util.Objects;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务摘要修复器：30s 周期摘要校验不一致时，按 per-source anchor 向量做最小代价修复。
 * <p>
 * 设计基线（§7.5 / P0-4）：
 * <ul>
 *   <li><b>单侧发起</b>：只由 {@code nodeId} 字典序较小的一方发起，避免双向同时对齐产生</li>
 *   <li><b>单服务 single-flight</b>：同一服务同一时刻仅一个修复任务，重复校验直接返回 IN_FLIGHT；</li>
 *   <li><b>先增量后快照</b>：逐 source 比较 anchor，对端领先且缺口仍落在保留窗口内
 *       （本地 appliedSeq ≥ 对端 prunedThroughSeq）时请求 Gap 增量修复；</li>
 *   <li><b>兜底快照</b>：anchor 相同但摘要仍不一致（例如 LWW/墓碑差异）时，拉取整服务内部
 *       快照并走 bootstrap 安装（保留本地 source 权威）。</li>
 * </ul>
 * 修复调度只更新同步协调器状态，真正的 RPC/快照拉取由调度线程在后续 syncStep 中完成，
 * 避免在摘要校验线程内长时间阻塞。
 */
public final class ServiceDigestRepairer {
    /** AP 引擎：本地状态与摘要输入来源。 */
    private final ApEngine engine;
    /** 同步协调器：接收修复请求并驱动 Gap/快照对齐。 */
    private final ApSyncCoordinator coordinator;
    /** 注入时钟（保留用于未来退避/节流扩展）。 */
    private final Clock clock;
    /** 可选指标注册表；null 表示不采集摘要指标。 */
    private final MetricsRegistry metrics;
    /** 单服务 single-flight 标记。 */
    private final ConcurrentHashMap<ServiceKey, Boolean> inFlight = new ConcurrentHashMap<ServiceKey, Boolean>();

    /** 构造摘要修复器。 */
    public ServiceDigestRepairer(ApEngine engine, ApSyncCoordinator coordinator, Clock clock) {
        this(engine, coordinator, clock, null);
    }

    /**
     * 构造带指标注册表的摘要修复器。
     *
     * @param engine      AP 引擎，不能为空
     * @param coordinator 同步协调器，不能为空
     * @param clock       注入时钟，不能为空
     * @param metrics     节点级指标注册表，可为 null
     */
    public ServiceDigestRepairer(ApEngine engine, ApSyncCoordinator coordinator, Clock clock,
                                 MetricsRegistry metrics) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.metrics = metrics;
    }

    /**
     * 对指定对端、指定服务做一次摘要校验与修复。
     *
     * @param localNodeId 本节点 ID
     * @param peerNodeId  对端节点 ID
     * @param serviceKey  服务键
     * @param transport   同步传输实现
     * @return 本次校验/修复结论
     */
    public RepairOutcome checkAndRepair(String localNodeId, String peerNodeId, ServiceKey serviceKey,
                                        SyncTransport transport) {
        Objects.requireNonNull(localNodeId, "localNodeId");
        Objects.requireNonNull(peerNodeId, "peerNodeId");
        Objects.requireNonNull(serviceKey, "serviceKey");
        Objects.requireNonNull(transport, "transport");
        // 规则 1：只允许字典序较小的 nodeId 发起，避免双向同时修复互相踩踏。
        if (localNodeId.compareTo(peerNodeId) >= 0) {
            return RepairOutcome.SKIPPED_NOT_INITIATOR;
        }
        // 规则 2：单服务 single-flight，已有修复执行中直接跳过。
        if (inFlight.putIfAbsent(serviceKey, Boolean.TRUE) != null) {
            return RepairOutcome.IN_FLIGHT;
        }
        try {
            ServiceDigestResult remote = transport.serviceDigest(peerNodeId, serviceKey);
            if (remote == null || !remote.ok()) {
                return RepairOutcome.FAILED;
            }
            InternalApSnapshot local = engine.captureInternalSnapshot(serviceKey);
            String localDigest = ServiceDigestCalculator.digest(local);
            if (metrics != null) {
                metrics.increment(MetricNames.AP_DIGEST_CHECK_TOTAL);
            }
            if (localDigest.equals(remote.digest())) {
                return RepairOutcome.MATCHED;
            }
            if (metrics != null) {
                metrics.increment(MetricNames.AP_DIGEST_MISMATCH_TOTAL);
            }
            // 规则 3：先按 source anchor 尝试增量修复（窗口内走 Gap，窗口外走快照）。
            if (schedulePerSourceRepairs(local, remote, serviceKey)) {
                return RepairOutcome.REPAIR_SCHEDULED;
            }
            // 本端各 source 均严格领先对端（anchor 推进更远且对端没有更新的来源）时，差异只能由
            // 本端向对端推送补齐；若此时从落后对端拉快照会回退本地已应用进度，必须跳过。
            if (isLocalStrictlyAhead(local, remote, localNodeId)) {
                return RepairOutcome.SKIPPED_LOCAL_AHEAD;
            }
            // 规则 4：anchor 无法解释摘要差异（例如墓碑/LWW 差异），直接拉整服务快照兜底。
            InternalApSnapshot snapshot = transport.fetchInternalSnapshot(peerNodeId, serviceKey, null);
            if (snapshot == null) {
                return RepairOutcome.FAILED;
            }
            if (!engine.installBootstrapSnapshot(serviceKey, snapshot)) {
                return RepairOutcome.FAILED;
            }
            return RepairOutcome.BOOTSTRAPPED;
        } finally {
            inFlight.remove(serviceKey);
        }
    }

    /**
     * 逐 remote anchor 比较本地 anchor，并为落后的 source 分派修复动作。
     *
     * @return true 表示至少为一个 source 安排了 Gap 或快照修复
     */
    private boolean schedulePerSourceRepairs(InternalApSnapshot local, ServiceDigestResult remote,
                                             ServiceKey serviceKey) {
        boolean scheduled = false;
        for (SourceAnchor remoteAnchor : remote.anchors().values()) {
            String source = remoteAnchor.sourceNodeId();
            SourceAnchor localAnchor = local.anchors().get(source);
            if (localAnchor == null) {
                // 本地完全没有该 source 锚点：需要整源快照建立基线。
                coordinator.requestSnapshot(source, serviceKey, "digest repair: missing local anchor");
                scheduled = true;
                continue;
            }
            if (remoteAnchor.epoch() > localAnchor.epoch()) {
                // 对端已感知该源新 epoch：本地走 source scope 快照对齐。
                coordinator.requestSnapshot(source, serviceKey, "digest repair: newer source epoch");
                scheduled = true;
                continue;
            }
            if (remoteAnchor.epoch() < localAnchor.epoch()) {
                // 本端 epoch 更新（对端落后），等待对端/摘要后续收敛，本端不反向拉旧数据。
                continue;
            }
            if (remoteAnchor.appliedSeq() <= localAnchor.appliedSeq()) {
                // 本端已应用不低于对端的位置，此 source 不落后。
                continue;
            }
            if (localAnchor.appliedSeq() >= remoteAnchor.prunedThroughSeq()) {
                // 缺口起点仍在源端保留窗口内：走区间增量补齐。
                coordinator.requestGapRepair(source, serviceKey);
            } else {
                // 缺口超出保留窗口：只能升级内部快照。
                coordinator.requestSnapshot(source, serviceKey, "digest repair: gap outside retention");
            }
            scheduled = true;
        }
        return scheduled;
    }

    /**
     * 判断本地 anchor 向量是否严格领先对端且不存在对端领先的 source。
     * <p>
     * 语义：忽略本节点自身 source（其数据由本端权威持有，快照合并时不会被覆盖），
     * 其余每个 anchor 都能在对端找到且 epoch/appliedSeq 不低于对端，并且至少存在一个
     * source 严格大于对端（或对端缺失该 source）。任何对端领先的 source 都返回 false，
     * 由 {@link #schedulePerSourceRepairs} 的处理路径负责。
     */
    private boolean isLocalStrictlyAhead(InternalApSnapshot local, ServiceDigestResult remote,
                                         String localNodeId) {
        boolean strictlyAhead = false;
        Map<String, SourceAnchor> remoteAnchors = remote.anchors();
        for (SourceAnchor localAnchor : local.anchors().values()) {
            if (localAnchor.sourceNodeId().equals(localNodeId)) {
                // 本节点自身 source 不参与"是否应从对端拉取"判断。
                continue;
            }
            SourceAnchor remoteAnchor = remoteAnchors.get(localAnchor.sourceNodeId());
            if (remoteAnchor == null) {
                strictlyAhead = true;
                continue;
            }
            if (localAnchor.epoch() != remoteAnchor.epoch()) {
                if (localAnchor.epoch() > remoteAnchor.epoch()) {
                    strictlyAhead = true;
                    continue;
                }
                return false;
            }
            if (localAnchor.appliedSeq() > remoteAnchor.appliedSeq()) {
                strictlyAhead = true;
            } else if (localAnchor.appliedSeq() < remoteAnchor.appliedSeq()) {
                return false;
            }
        }
        return strictlyAhead;
    }

    /** 摘要修复结论。 */
    public enum RepairOutcome {
        /** 摘要一致，无需修复。 */
        MATCHED,
        /** 本节点不是字典序较小方，不发起修复。 */
        SKIPPED_NOT_INITIATOR,
        /** 本端 anchor 严格领先对端：等待增量推送补齐，禁止从落后对端拉快照回退本地进度。 */
        SKIPPED_LOCAL_AHEAD,
        /** 同服务已有修复在执行（single-flight）。 */
        IN_FLIGHT,
        /** 摘要不一致，已为落后 source 安排 Gap/快照修复。 */
        REPAIR_SCHEDULED,
        /** anchor 无法解释差异，已直接安装整服务 bootstrap 快照。 */
        BOOTSTRAPPED,
        /** 对端不可达、响应失败或快照安装失败。 */
        FAILED
    }
}

