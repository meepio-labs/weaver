package com.meepio.middleware.weaver.server.metrics;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.cluster.ClusterRuntime;

import java.util.List;
import java.util.Objects;

/**
 * 节点级瞬时指标采样器：在管理面读取指标快照前刷新 Gauge 类指标。
 *
 * <p>为什么采用快照前采样而不是常驻后台线程：Gauge 多为可升可降的当前状态量（服务数、会话数、
 * 订阅数、待推送服务数、SWIM 成员计数、Gap 缓冲深度、待补拉 peer 数），在指标被读取时按需采样
 * 不增加额外调度线程，也不会打扰数据面；所有读取均为线程安全的只读快照调用。</p>
 *
 * <p>单节点模式（{@code clusterRuntime == null}）下 SWIM 指标按本节点 1 条 ALIVE、其余为 0 输出，
 * 同步相关 Gauge 为 0；未启用 CP 不影响本采样器。</p>
 *
 * <p>线程安全：无可变状态；可被多个管理 HTTP 读线程并发调用（各 Gauge 使用 AtomicLong）。</p>
 *
 * @since 0.1.0
 */
public final class NodeMetricsCollector implements Runnable {
    /** 本地 AP 引擎（服务/会话计数）。 */
    private final ApEngine engine;
    /** 订阅注册表（订阅连接/服务计数）。 */
    private final SubscriptionRegistry subscriptions;
    /** 推送分发器（待推送合并服务数）。 */
    private final PushDispatcher dispatcher;
    /** 集群运行时；单节点模式为 null。 */
    private final ClusterRuntime clusterRuntime;
    /** 节点级共享指标注册表。 */
    private final MetricsRegistry metrics;

    /**
     * 构造节点指标采样器。
     *
     * @param engine         AP 引擎，不能为空
     * @param subscriptions  订阅注册表，不能为空
     * @param dispatcher     推送分发器，不能为空
     * @param clusterRuntime 集群运行时，可为 null（单节点模式）
     * @param metrics        节点级指标注册表，不能为空
     */
    public NodeMetricsCollector(ApEngine engine, SubscriptionRegistry subscriptions, PushDispatcher dispatcher,
                                ClusterRuntime clusterRuntime, MetricsRegistry metrics) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.clusterRuntime = clusterRuntime;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    /** {@inheritDoc} 等价于 {@link #refresh()}。 */
    @Override
    public void run() {
        refresh();
    }

    /**
     * 刷新全部节点级 Gauge 指标。
     *
     * <p>执行流程：AP 服务/会话计数 → 推送订阅/待推送/被订阅服务计数 →（集群模式）SWIM 成员分桶计数、
     * 同步流与 Gap 缓冲深度、待补拉 peer 数；单节点模式写入本节点 ALIVE=1 与同步类 0。</p>
     */
    public void refresh() {
        // AP / 推送基础计数：只读快照，O(服务数/会话数/订阅数)。
        metrics.gauge(MetricNames.AP_SERVICES).set(engine.serviceKeys().size());
        metrics.gauge(MetricNames.AP_SESSIONS).set(engine.sessions().size());
        metrics.gauge(MetricNames.PUSH_SUBSCRIPTIONS).set(subscriptions.size());
        metrics.gauge(MetricNames.PUSH_SUBSCRIBED_SERVICES).set(subscriptions.serviceCount());
        metrics.gauge(MetricNames.PUSH_PENDING_SERVICES).set(dispatcher.pendingServices());

        if (clusterRuntime == null) {
            // 单节点模式：成员仅本节点 ALIVE，无同步流与待补拉。
            metrics.gauge(MetricNames.SWIM_ALIVE_MEMBERS).set(1L);
            metrics.gauge(MetricNames.SWIM_SUSPECT_MEMBERS).set(0L);
            metrics.gauge(MetricNames.SWIM_DEAD_MEMBERS).set(0L);
            metrics.gauge(MetricNames.SYNC_FLOWS).set(0L);
            metrics.gauge(MetricNames.AP_GAP_BUFFER_DEPTH).set(0L);
            metrics.gauge(MetricNames.PEER_PENDING_RESYNC).set(0L);
            return;
        }

        // SWIM 成员计数：本节点固定 ALIVE + 对等成员按状态分桶（membersSnapshot 不含本节点）。
        long alive = 1L;
        long suspect = 0L;
        long dead = 0L;
        List<MemberState> members = clusterRuntime.swimRuntime().membersSnapshot();
        for (MemberState member : members) {
            if (member.status() == MemberStatus.ALIVE) {
                alive++;
            } else if (member.status() == MemberStatus.SUSPECT) {
                suspect++;
            } else if (member.status() == MemberStatus.DEAD) {
                dead++;
            }
        }
        metrics.gauge(MetricNames.SWIM_ALIVE_MEMBERS).set(alive);
        metrics.gauge(MetricNames.SWIM_SUSPECT_MEMBERS).set(suspect);
        metrics.gauge(MetricNames.SWIM_DEAD_MEMBERS).set(dead);

        // 同步状态流与 Gap 缓冲深度：遍历协调器只读状态条目统计（通常仅少量活跃流）。
        ApSyncCoordinator coordinator = clusterRuntime.coordinator();
        List<ApSyncCoordinator.StatusEntry> entries = coordinator.statusEntries();
        long bufferedEvents = 0L;
        for (ApSyncCoordinator.StatusEntry entry : entries) {
            ApSyncCoordinator.SyncStatus status = entry.status();
            if (status != null) {
                bufferedEvents += Math.max(0, status.bufferedEvents());
            }
        }
        metrics.gauge(MetricNames.SYNC_FLOWS).set(entries.size());
        metrics.gauge(MetricNames.AP_GAP_BUFFER_DEPTH).set(bufferedEvents);
        metrics.gauge(MetricNames.PEER_PENDING_RESYNC).set(clusterRuntime.syncSender().pendingRepairKeys().size());
    }
}
