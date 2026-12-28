package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.api.ApplyResult;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 同步状态/受控动作适配器与指标适配器单测。
 *
 * <p>使用真实 {@link ApSyncCoordinator} + {@link ApEngine} 构造 anchor 与协调器混合状态，
 * 验证合并口径、稳定排序分页、受控动作受理语义与指标只读快照。</p>
 */
class AdminSyncAdaptersTest {
    /** 固定虚拟时间。 */
    private static final long NOW_MS = 3_000_000L;
    /** AP orders 服务键。 */
    private static final ServiceKey ORDERS = ServiceKey.of("ns", "default", "orders");
    /** AP payments 服务键。 */
    private static final ServiceKey PAYMENTS = ServiceKey.of("ns", "default", "payments");
    /** 管理面 orders 标识。 */
    private static final ServiceId ORDERS_ID = ServiceId.of("ns", "default", "orders");

    /** 本用例虚拟时钟。 */
    private final ManualClock clock = new ManualClock(NOW_MS);
    /** 本用例 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-local", 7L, RegistryConfig.defaults(), clock, null);

    /**
     * 场景：同步状态合并 anchor 水位与协调器状态机；无 anchor/状态的流返回 null；列表稳定排序分页。
     */
    @Test
    void syncStatusCombinesAnchorAndCoordinatorAndPagesInStableOrder() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);

        // 1) node-b -> orders：协调器首次接收事件进入快照对齐并缓冲；随后手工应用该事件推进 anchor。
        ChangeEvent ordersEvent = remoteRegisterEvent("node-b", 3L, 1L, ORDERS, "10.0.1.1", 8080);
        assertThat(coordinator.receive(ordersEvent))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_SNAPSHOT);
        assertThat(engine.applyRemoteChange(ordersEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.applyPrunedThroughSeq(ORDERS, "node-b", 3L, 1L)).isTrue();

        // 2) node-c -> payments：只触发协调器快照对齐（anchor epoch=5、applied=0）。
        ChangeEvent paymentsEvent = remoteRegisterEvent("node-c", 5L, 1L, PAYMENTS, "10.0.2.1", 9090);
        assertThat(coordinator.receive(paymentsEvent))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_SNAPSHOT);

        AdminSyncStatusAdapter adapter = new AdminSyncStatusAdapter(engine, coordinator, clock);
        PageResult<SyncStatusView> page = adapter.list(PageRequest.of(1, 50, 50, 200));
        // 每个 AP 服务在状态初始化时都会写入本节点 anchor（node-local），因此总流数为 2 条本节点流 + 2 条远端流。
        assertThat(page.total()).isEqualTo(4L);
        assertThat(page.items()).extracting(SyncStatusView::sourceNodeId)
                .containsExactly("node-b", "node-c", "node-local", "node-local");

        SyncStatusView ordersView = page.items().get(0);
        assertThat(ordersView.service()).isEqualTo(ORDERS_ID);
        assertThat(ordersView.epoch()).isEqualTo(3L);
        assertThat(ordersView.appliedSeq()).isEqualTo(1L);
        assertThat(ordersView.prunedThroughSeq()).isEqualTo(1L);
        assertThat(ordersView.syncState()).isEqualTo("SNAPSHOT_SYNCING");
        assertThat(ordersView.bufferedEvents()).isEqualTo(1);
        assertThat(ordersView.retries()).isEqualTo(0);
        assertThat(ordersView.lastError()).contains("new epoch 3");
        assertThat(ordersView.capturedAtMs()).isEqualTo(NOW_MS);

        SyncStatusView paymentsView = page.items().get(1);
        assertThat(paymentsView.service()).isEqualTo(ServiceId.of("ns", "default", "payments"));
        // anchor 由 resetSourceForNewEpoch 创建为 epoch=5、applied=0、pruned=0；状态机仍处快照对齐。
        assertThat(paymentsView.epoch()).isEqualTo(5L);
        assertThat(paymentsView.appliedSeq()).isEqualTo(0L);
        assertThat(paymentsView.prunedThroughSeq()).isEqualTo(0L);
        assertThat(paymentsView.syncState()).isEqualTo("SNAPSHOT_SYNCING");
        assertThat(paymentsView.bufferedEvents()).isEqualTo(1);
        assertThat(paymentsView.lastError()).contains("new epoch 5");

        // 本节点 anchor 流：无协调器状态，按默认 LIVE 呈现，水位来自 AP 快照中的本节点 anchor。
        SyncStatusView localOrdersView = page.items().get(2);
        assertThat(localOrdersView.sourceNodeId()).isEqualTo("node-local");
        assertThat(localOrdersView.service()).isEqualTo(ORDERS_ID);
        assertThat(localOrdersView.epoch()).isEqualTo(7L);
        assertThat(localOrdersView.appliedSeq()).isEqualTo(0L);
        assertThat(localOrdersView.syncState()).isEqualTo("LIVE");
        assertThat(localOrdersView.bufferedEvents()).isEqualTo(0);
        SyncStatusView localPaymentsView = page.items().get(3);
        assertThat(localPaymentsView.sourceNodeId()).isEqualTo("node-local");
        assertThat(localPaymentsView.service()).isEqualTo(ServiceId.of("ns", "default", "payments"));

        // 分页：第 2 页只有 node-c；越界页为空列表。
        PageResult<SyncStatusView> secondPage = adapter.list(PageRequest.of(2, 1, 1, 200));
        assertThat(secondPage.items()).extracting(SyncStatusView::sourceNodeId).containsExactly("node-c");
        assertThat(secondPage.hasMore()).isTrue();
        PageResult<SyncStatusView> lastPage = adapter.list(PageRequest.of(4, 1, 1, 200));
        assertThat(lastPage.items()).hasSize(1);
        assertThat(lastPage.items().get(0).service()).isEqualTo(ServiceId.of("ns", "default", "payments"));
        assertThat(lastPage.hasMore()).isFalse();
        assertThat(adapter.list(PageRequest.of(9, 1, 1, 200)).items()).isEmpty();

        // 单条查询：命中返回与列表一致视图；不存在返回 null。
        SyncStatusView single = adapter.status("node-b", ORDERS_ID);
        assertThat(single).isNotNull();
        assertThat(single.appliedSeq()).isEqualTo(1L);
        assertThat(adapter.status("node-b", ServiceId.of("ns", "default", "payments"))).isNull();
        assertThat(adapter.status("node-c", ORDERS_ID)).isNull();
        assertThat(adapter.status("node-x", ORDERS_ID)).isNull();
    }

    /**
     * 场景：受控同步动作只统计真实受影响对端，未启动时返回未受理且不调用底层动作。
     */
    @Test
    void syncActionsReportAcceptedFlagAndAffectedPeerCount() {
        final List<ServiceKey> digestKeys = new ArrayList<ServiceKey>();
        final List<ServiceKey> snapshotKeys = new ArrayList<ServiceKey>();
        final boolean[] started = {true};
        final int[] snapshotScheduled = {3};
        AdminSyncActionAdapter.ClusterSyncActions actions = new AdminSyncActionAdapter.ClusterSyncActions() {
            @Override
            public boolean isStarted() {
                return started[0];
            }

            @Override
            public List<String> livePeers() {
                return Arrays.asList("node-a", "node-b", "node-c");
            }

            @Override
            public boolean triggerDigestCheck(ServiceKey serviceKey) {
                digestKeys.add(serviceKey);
                return true;
            }

            @Override
            public int requestSnapshotSync(ServiceKey serviceKey) {
                snapshotKeys.add(serviceKey);
                return snapshotScheduled[0];
            }
        };
        AdminSyncActionAdapter adapter = new AdminSyncActionAdapter(actions, "node-b");

        // 摘要校验沿用「nodeId 较小方发起」：本节点 node-b 只对 node-c 有发起资格（node-a 更小、自身跳过）。
        SyncActionResult digest = adapter.triggerDigestCheck(ORDERS_ID);
        assertThat(digest.action()).isEqualTo("digest-check");
        assertThat(digest.service()).isEqualTo(ORDERS_ID);
        assertThat(digest.accepted()).isTrue();
        assertThat(digest.affectedPeers()).isEqualTo(1);
        assertThat(digest.message()).contains("1 peer");
        assertThat(digestKeys).containsExactly(ORDERS);

        SyncActionResult snapshot = adapter.triggerSnapshotSync(ORDERS_ID);
        assertThat(snapshot.action()).isEqualTo("snapshot-sync");
        assertThat(snapshot.service()).isEqualTo(ORDERS_ID);
        assertThat(snapshot.accepted()).isTrue();
        assertThat(snapshot.affectedPeers()).isEqualTo(3);
        assertThat(snapshot.message()).contains("3 peer");
        assertThat(snapshotKeys).containsExactly(ORDERS);

        // 集群运行中但没有存活对端：快照动作受理成功但 affectedPeers=0。
        snapshotScheduled[0] = 0;
        SyncActionResult zeroPeers = adapter.triggerSnapshotSync(ORDERS_ID);
        assertThat(zeroPeers.accepted()).isTrue();
        assertThat(zeroPeers.affectedPeers()).isEqualTo(0);
        assertThat(zeroPeers.message()).contains("no live peers");

        // 集群运行时未启动：两个动作都不受理、不调用底层动作。
        started[0] = false;
        SyncActionResult stoppedDigest = adapter.triggerDigestCheck(ORDERS_ID);
        assertThat(stoppedDigest.accepted()).isFalse();
        assertThat(stoppedDigest.affectedPeers()).isEqualTo(0);
        assertThat(stoppedDigest.message()).contains("not started");
        assertThat(digestKeys).hasSize(1);

        SyncActionResult stoppedSnapshot = adapter.triggerSnapshotSync(ORDERS_ID);
        assertThat(stoppedSnapshot.accepted()).isFalse();
        assertThat(stoppedSnapshot.affectedPeers()).isEqualTo(0);
        assertThat(stoppedSnapshot.message()).contains("not started");
        assertThat(snapshotKeys).hasSize(2);
    }

    /**
     * 场景：指标适配器只读输出已注册计数器快照、按名称排序；未启用 CP 返回空列表。
     */
    @Test
    void metricsAdapterReturnsSortedReadOnlySnapshotAndEmptyWhenCpDisabled() {
        MetricsRegistry registry = new MetricsRegistry();
        registry.increment("cp_apply_total");
        registry.increment("cp_apply_total");
        registry.counter("cp_raft_term").add(7L);

        AdminMetricsAdapter adapter = new AdminMetricsAdapter(registry);
        List<MetricView> snapshot = adapter.snapshot();
        assertThat(snapshot).extracting(MetricView::name)
                .containsExactly("cp_apply_total", "cp_raft_term");
        assertThat(snapshot.get(0).value()).isEqualTo(2L);
        assertThat(snapshot.get(1).value()).isEqualTo(7L);
        // 读取快照不创建缺失指标。
        assertThat(registry.snapshot()).hasSize(2);
        assertThat(registry.value("not_registered")).isEqualTo(0L);

        assertThat(new AdminMetricsAdapter(null).snapshot()).isEmpty();
        assertThat(new AdminMetricsAdapter(new MetricsRegistry()).snapshot()).isEmpty();
    }

    /**
     * 构造一条来自远端源的 REGISTER 变更事件（用于驱动同步协调器与 anchor）。
     *
     * @param source     源节点 ID
     * @param epoch      源 epoch
     * @param seq        源 seq
     * @param serviceKey 服务键
     * @param host       实例主机
     * @param port       实例端口
     * @return 变更事件
     */
    private static ChangeEvent remoteRegisterEvent(String source, long epoch, long seq, ServiceKey serviceKey,
                                                   String host, int port) {
        InstanceKey key = InstanceKey.of(serviceKey, host, port);
        InstanceRegistration registration = InstanceRegistration.of(serviceKey, host, port,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "default");
        InstanceRecord record = InstanceRecord.registered(key, source + ":" + epoch + ":" + seq, source, epoch,
                seq, "remote-session", registration,
                EventVersion.of(NOW_MS + seq, 0L, source, false), NOW_MS);
        return ChangeEvent.forRecord(source, epoch, seq, ChangeType.REGISTER, record);
    }
}
