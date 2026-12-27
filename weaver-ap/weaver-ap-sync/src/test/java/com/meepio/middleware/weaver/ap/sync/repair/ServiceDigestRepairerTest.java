package com.meepio.middleware.weaver.ap.sync.repair;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncState;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.ap.sync.digest.ServiceDigestCalculator;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ServiceDigestRepairer} 单测：覆盖发起规则（nodeId 较小方）、摘要一致判定、
 * 缺 anchor / 新 epoch / 保留窗口内走 Gap / 超出保留窗口走快照、anchor 相同但摘要不同走整服务快照，
 * 以及单服务 single-flight 与执行完成后释放标记。
 */
class ServiceDigestRepairerTest {
    /** 本节点 ID（字典序较小，是合法发起方）。 */
    private static final String LOCAL_NODE = "node-a";
    /** 对端节点 ID。 */
    private static final String PEER_NODE = "node-b";
    /** 远端源节点 ID。 */
    private static final String SOURCE = "node-c";
    /** 源 epoch。 */
    private static final long SOURCE_EPOCH = 7L;
    /** 初始虚拟时间。 */
    private static final long T0 = 1_000_000L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(T0);
    /** 本地 AP 引擎。 */
    private final ApEngine engine = new ApEngine(LOCAL_NODE, 10L, RegistryConfig.defaults(), clock, null);
    /** 同步协调器：接收修复器分派的 Gap/快照状态。 */
    private final ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
    /** 被测摘要修复器。 */
    private final ServiceDigestRepairer repairer = new ServiceDigestRepairer(engine, coordinator, clock);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");

    /** 构造只含单个 source anchor 的远端内部快照（用于计算真实摘要）。 */
    private static InternalApSnapshot snapshotWithAnchor(ServiceKey service, String source, long epoch,
                                                         long appliedSeq, long prunedThroughSeq) {
        PersistentMap<InstanceKey, InstanceRecord> records = PersistentMap.empty();
        PersistentMap<HealthKey, HealthRecord> health = PersistentMap.empty();
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(source, new SourceAnchor(source, epoch, appliedSeq, prunedThroughSeq));
        return new InternalApSnapshot(service, 1L, records, health, anchors, T0);
    }

    /** 构造远端摘要响应（anchor 向量来自给定快照）。 */
    private static ServiceDigestResult remoteResult(ServiceKey service, InternalApSnapshot remoteSnapshot) {
        Map<String, SourceAnchor> anchors = new java.util.LinkedHashMap<String, SourceAnchor>();
        for (Map.Entry<String, SourceAnchor> entry : remoteSnapshot.anchors().entries()) {
            anchors.put(entry.getKey(), entry.getValue());
        }
        return ServiceDigestResult.success(service, ServiceDigestCalculator.digest(remoteSnapshot),
                1L, 0L, anchors, 0L);
    }

    /** 在本地引擎预置某 source 的 anchor（模拟此前已完成对齐）。 */
    private void primeLocalAnchor(long epoch, long appliedSeq, long prunedThroughSeq) {
        InternalApSnapshot baseline = snapshotWithAnchor(service, SOURCE, epoch, appliedSeq, prunedThroughSeq);
        assertThat(engine.installSourceSnapshot(service, SOURCE, baseline)).isTrue();
    }

    /** 非字典序较小方不得发起修复，也不能产生任何 RPC。 */
    @Test
    void nonInitiatorSkipsRepairWithoutCallingTransport() {
        RecordingTransport transport = new RecordingTransport();
        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair("node-z", LOCAL_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.SKIPPED_NOT_INITIATOR);
        assertThat(transport.digestCalls).isZero();
        assertThat(transport.fetchCalls).isZero();
    }

    /** 摘要一致：直接返回 MATCHED，不触发任何修复动作。 */
    @Test
    void matchingDigestReturnsMatched() {
        InternalApSnapshot localSnapshot = engine.captureInternalSnapshot(service);
        ServiceDigestResult remote = ServiceDigestResult.success(service,
                ServiceDigestCalculator.digest(localSnapshot), localSnapshot.apRev(), 0L,
                Collections.<String, SourceAnchor>emptyMap(), 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remote;

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.MATCHED);
        assertThat(transport.digestCalls).isEqualTo(1);
        assertThat(transport.fetchCalls).isZero();
        assertThat(coordinator.pendingKeys()).isEmpty();
    }

    /** 本地完全没有远端 source anchor：安排该源的内部快照对齐。 */
    @Test
    void missingLocalAnchorSchedulesSnapshotRepair() {
        InternalApSnapshot remoteSnapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH, 5L, 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remoteResult(service, remoteSnapshot);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.REPAIR_SCHEDULED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
        assertThat(coordinator.pendingKeys()).containsExactly(
                new ApSyncCoordinator.PeerServiceKey(SOURCE, service));
    }

    /** 本地落后但对端截断水位未越过本地已应用位置：走 Gap 增量修复。 */
    @Test
    void gapWithinRetentionSchedulesIncrementalRepair() {
        primeLocalAnchor(SOURCE_EPOCH, 2L, 0L);
        InternalApSnapshot remoteSnapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH, 5L, 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remoteResult(service, remoteSnapshot);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.REPAIR_SCHEDULED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.GAP_BUFFERING);
    }

    /** 对端日志截断水位越过了本地 appliedSeq：增量不可用，升级为该源内部快照对齐。 */
    @Test
    void gapOutsideRetentionSchedulesSnapshotRepair() {
        primeLocalAnchor(SOURCE_EPOCH, 2L, 0L);
        // 对端已截断到 seq=4，本地只应用到 2：无法再区间拉取。
        InternalApSnapshot remoteSnapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH, 5L, 4L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remoteResult(service, remoteSnapshot);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.REPAIR_SCHEDULED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** 对端已感知该源新 epoch：本地必须走 source scope 快照对齐。 */
    @Test
    void newerRemoteEpochSchedulesSnapshotRepair() {
        primeLocalAnchor(SOURCE_EPOCH, 2L, 0L);
        InternalApSnapshot remoteSnapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH + 1L, 1L, 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remoteResult(service, remoteSnapshot);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.REPAIR_SCHEDULED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** anchor 完全相同但摘要仍不一致：增量无法解释差异，拉整服务内部快照 bootstrap 兜底。 */
    @Test
    void matchingAnchorsButDifferentDigestBootstrapsWholeSnapshot() {
        primeLocalAnchor(SOURCE_EPOCH, 2L, 0L);
        SourceAnchor sameAnchor = new SourceAnchor(SOURCE, SOURCE_EPOCH, 2L, 0L);
        // 故意给出与本地计算不一致的摘要，模拟墓碑/LWW 等 anchors 无法解释的差异。
        ServiceDigestResult remote = ServiceDigestResult.success(service, "different-digest", 9L, 0L,
                Collections.singletonMap(SOURCE, sameAnchor), 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remote;
        transport.snapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH, 2L, 0L);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.BOOTSTRAPPED);
        assertThat(transport.fetchCalls).isEqualTo(1);
        assertThat(transport.lastFetchSource).isNull();
    }

    /** 本地对非自身 source 的 anchor 严格领先对端：不能反向拉取快照回退本地进度，应跳过本轮修复。 */
    @Test
    void localStrictlyAheadSkipsRepairToAvoidRegression() {
        primeLocalAnchor(SOURCE_EPOCH, 10L, 0L);
        InternalApSnapshot remoteSnapshot = snapshotWithAnchor(service, SOURCE, SOURCE_EPOCH, 5L, 0L);
        RecordingTransport transport = new RecordingTransport();
        transport.remote = remoteResult(service, remoteSnapshot);

        ServiceDigestRepairer.RepairOutcome outcome =
                repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, transport);

        assertThat(outcome).isEqualTo(ServiceDigestRepairer.RepairOutcome.SKIPPED_LOCAL_AHEAD);
        assertThat(transport.fetchCalls).isZero();
        assertThat(coordinator.pendingKeys()).isEmpty();
    }

    /** 同一服务并发校验：single-flight 只允许一个修复执行，完成后释放标记。 */
    @Test
    void concurrentCheckIsSingleFlightAndReleasesAfterCompletion() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final RecordingTransport blocking = new RecordingTransport() {
            @Override
            public ServiceDigestResult serviceDigest(String peer, ServiceKey serviceKey) {
                digestCalls++;
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }
        };
        final AtomicReference<ServiceDigestRepairer.RepairOutcome> first =
                new AtomicReference<ServiceDigestRepairer.RepairOutcome>();
        Thread worker = new Thread(new Runnable() {
            @Override
            public void run() {
                first.set(repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, blocking));
            }
        });
        worker.start();
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        // 修复占用期间第二次校验直接返回 IN_FLIGHT。
        assertThat(repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, new RecordingTransport()))
                .isEqualTo(ServiceDigestRepairer.RepairOutcome.IN_FLIGHT);
        release.countDown();
        worker.join(5_000L);
        assertThat(first.get()).isEqualTo(ServiceDigestRepairer.RepairOutcome.FAILED);

        // 完成后 single-flight 标记已释放，可再次进入校验流程（响应失败返回 FAILED 而非 IN_FLIGHT）。
        RecordingTransport after = new RecordingTransport();
        assertThat(repairer.checkAndRepair(LOCAL_NODE, PEER_NODE, service, after))
                .isEqualTo(ServiceDigestRepairer.RepairOutcome.FAILED);
    }

    /** 可编程同步传输替身：记录摘要/快照调用并按配置返回。 */
    private static class RecordingTransport implements SyncTransport {
        /** 远端摘要响应。 */
        ServiceDigestResult remote;
        /** 远端内部快照响应。 */
        InternalApSnapshot snapshot;
        /** 摘要调用次数。 */
        int digestCalls;
        /** 内部快照调用次数。 */
        int fetchCalls;
        /** 最近一次快照请求的 sourceNodeId。 */
        String lastFetchSource;

        @Override
        public SyncBatch pullChanges(String peer, PullChangesCommand command) {
            return null;
        }

        @Override
        public InternalApSnapshot fetchInternalSnapshot(String peer, ServiceKey serviceKey, String sourceNodeId) {
            fetchCalls++;
            lastFetchSource = sourceNodeId;
            return snapshot;
        }

        @Override
        public ServiceDigestResult serviceDigest(String peer, ServiceKey serviceKey) {
            digestCalls++;
            return remote;
        }

        @Override
        public EpochAnnounceAck announceEpoch(String peer, EpochAnnouncement announcement) {
            return null;
        }
    }
}

