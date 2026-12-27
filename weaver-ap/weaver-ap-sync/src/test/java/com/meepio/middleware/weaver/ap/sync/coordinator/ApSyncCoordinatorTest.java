package com.meepio.middleware.weaver.ap.sync.coordinator;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncState;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ApSyncCoordinator} 单测：覆盖顺序应用、重复/旧 epoch 丢弃、Gap 缓冲与区间补齐、
 * 截断/溢出升级快照、新 epoch 重置与快照对齐，以及 prunedThroughSeq 水位透传。
 */
class ApSyncCoordinatorTest {
    /** 本地节点 ID。 */
    private static final String LOCAL_NODE = "node-a";
    /** 本地 epoch。 */
    private static final long LOCAL_EPOCH = 10L;
    /** 对端源节点 ID。 */
    private static final String SOURCE = "node-b";
    /** 对端源 epoch。 */
    private static final long SOURCE_EPOCH = 7L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine(LOCAL_NODE, LOCAL_EPOCH, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("order");

    /** 构造指定 epoch/seq 的远端注册事件。 */
    private static ChangeEvent event(long epoch, long seq) {
        InstanceRegistration reg = InstanceFixtures.registration(InstanceFixtures.service("order"),
                "10.0.0." + seq, 8080 + (int) seq);
        InstanceRecord record = InstanceRecord.registered(reg.instanceKey(), "inst-" + seq, SOURCE, epoch, seq,
                "session-" + seq, reg, EventVersion.of(2_000_000L + seq, 0L, SOURCE, false), 2_000_000L + seq);
        return ChangeEvent.forRecord(SOURCE, epoch, seq, ChangeType.REGISTER, record);
    }

    /** 构造只含指定源的内部快照（含 anchor）。 */
    private static InternalApSnapshot sourceSnapshot(ServiceKey service, String source, long epoch, long appliedSeq,
                                                     ChangeEvent... events) {
        PersistentMap<InstanceKey, InstanceRecord> records = PersistentMap.empty();
        for (ChangeEvent event : events) {
            if (event.record() != null) {
                records = records.put(event.instanceKey(), event.record());
            }
        }
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(source, new SourceAnchor(source, epoch, appliedSeq, 0L));
        return new InternalApSnapshot(service, 1L, records,
                PersistentMap.empty(), anchors, 1_000_000L);
    }

    /** 预置本地已对齐的源 anchor（空视图基线），模拟该源此前已完成 bootstrap/快照对齐。 */
    private void primeAnchor(ApEngine target, long epoch, long appliedSeq) {
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(SOURCE, new SourceAnchor(SOURCE, epoch, appliedSeq, 0L));
        InternalApSnapshot baseline = new InternalApSnapshot(service, 1L, PersistentMap.empty(),
                PersistentMap.empty(), anchors, 1_000_000L);
        assertThat(target.installSourceSnapshot(service, SOURCE, baseline)).isTrue();
    }

    /** 首次遇到未知源事件时按新流处理：进入快照基线对齐而不是直接应用增量。 */
    @Test
    void firstEventFromUnknownSourceRequiresBaselineSnapshot() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_SNAPSHOT);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** 顺序事件即时应用；重复 seq 与旧 epoch 被丢弃且不推进 anchor。 */
    @Test
    void sequentialEventsApplyAndDuplicatesOrOldEpochAreDropped() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        assertThat(engine.anchor(service, SOURCE).appliedSeq()).isEqualTo(1L);

        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.DUPLICATE);
        assertThat(coordinator.receive(event(SOURCE_EPOCH - 1L, 5L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.DROPPED_OLD_EPOCH);
        assertThat(engine.anchor(service, SOURCE).appliedSeq()).isEqualTo(1L);
    }

    /** 跳号进入 GAP_BUFFERING 并缓冲当前事件；区间补齐后按序回放缓冲并回到 LIVE。 */
    @Test
    void gapBuffersFollowingEventsAndRepairsViaPullChangesThenReplays() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        // seq=3 跳号：进入 Gap 状态并缓冲 seq=3。
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 3L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_GAP);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.GAP_BUFFERING);

        final List<ChangeEvent> pulled = new ArrayList<ChangeEvent>();
        SyncTransport transport = new RecordingTransport() {
            @Override
            public SyncBatch pullChanges(String peer, PullChangesCommand command) {
                pulled.add(event(SOURCE_EPOCH, 2L));
                return new SyncBatch(SOURCE, SOURCE_EPOCH, command.serviceKey(),
                        Collections.singletonList(event(SOURCE_EPOCH, 2L)), false, 2L, 2L, 0L);
            }
        };
        ApSyncCoordinator.StepOutcome outcome = coordinator.syncStep(SOURCE, SOURCE, service, transport);
        assertThat(outcome).isEqualTo(ApSyncCoordinator.StepOutcome.GAP_REPAIRED);
        assertThat(pulled).hasSize(1);
        assertThat(engine.anchor(service, SOURCE).appliedSeq()).isEqualTo(3L);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.LIVE);
        assertThat(engine.record(event(SOURCE_EPOCH, 2L).instanceKey())).isNotNull();
        assertThat(engine.record(event(SOURCE_EPOCH, 3L).instanceKey())).isNotNull();
    }

    /** 区间拉取返回 truncated=true 时升级内部快照；快照对齐成功后回到 LIVE 并安装视图。 */
    @Test
    void truncatedPullEscalatesToInternalSnapshotAndInstallsIt() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 3L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_GAP);

        ChangeEvent baseline = event(SOURCE_EPOCH, 5L);
        SyncTransport transport = new RecordingTransport() {
            @Override
            public SyncBatch pullChanges(String peer, PullChangesCommand command) {
                return new SyncBatch(SOURCE, SOURCE_EPOCH, command.serviceKey(),
                        Collections.<ChangeEvent>emptyList(), true, 4L, 5L, 4L);
            }

            @Override
            public InternalApSnapshot fetchInternalSnapshot(String peer, ServiceKey serviceKey, String sourceNodeId) {
                return sourceSnapshot(serviceKey, SOURCE, SOURCE_EPOCH, 5L, baseline);
            }
        };
        ApSyncCoordinator.StepOutcome outcome = coordinator.syncStep(SOURCE, SOURCE, service, transport);
        assertThat(outcome).isEqualTo(ApSyncCoordinator.StepOutcome.SNAPSHOT_INSTALLED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.LIVE);
        assertThat(engine.anchor(service, SOURCE).appliedSeq()).isEqualTo(5L);
        assertThat(engine.record(baseline.instanceKey())).isNotNull();
    }

    /** 缓冲溢出立即标记需要快照，状态切换为 SNAPSHOT_SYNCING。 */
    @Test
    void gapBufferOverflowEscalatesToSnapshot() {
        RegistryConfig config = RegistryConfig.builder().gapBufferMaxEvents(2).build();
        ApEngine smallEngine = new ApEngine(LOCAL_NODE, LOCAL_EPOCH, config, clock, null);
        primeAnchor(smallEngine, SOURCE_EPOCH, 0L);
        ApSyncCoordinator coordinator = new ApSyncCoordinator(smallEngine, config, clock);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        // seq=3 触发 Gap 并占用 1 个槽位。
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 3L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_GAP);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 4L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_GAP);
        // 第三条缓冲事件溢出 → 升级快照。
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 5L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.SNAPSHOT_REQUIRED);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** 新 epoch 事件立即重置旧 source 状态并进入快照对齐；旧实例被清理。 */
    @Test
    void newEpochEventResetsSourceAndWaitsForSnapshot() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        ChangeEvent old = event(SOURCE_EPOCH, 1L);
        assertThat(coordinator.receive(old))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);

        ChangeEvent newEpoch = event(SOURCE_EPOCH + 1L, 1L);
        assertThat(coordinator.receive(newEpoch))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.BUFFERED_FOR_SNAPSHOT);
        assertThat(engine.record(old.instanceKey())).isNull();
        assertThat(engine.anchor(service, SOURCE).epoch()).isEqualTo(SOURCE_EPOCH + 1L);
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
    }

    /** 批量入口透传 prunedThroughSeq，推进本地 anchor 水位并清理对应墓碑。 */
    @Test
    void receiveBatchPropagatesPrunedThroughSeqWatermark() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        ChangeEvent event1 = event(SOURCE_EPOCH, 1L);
        assertThat(coordinator.receive(event1))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        assertThat(engine.anchor(service, SOURCE).prunedThroughSeq()).isZero();

        SyncBatch batch = new SyncBatch(SOURCE, SOURCE_EPOCH, service,
                Arrays.asList(event(SOURCE_EPOCH, 2L)), false, 2L, 2L, 2L);
        ApSyncCoordinator.BatchReceiveOutcome outcome = coordinator.receiveBatch(batch);
        assertThat(outcome.applied()).isEqualTo(1);
        assertThat(outcome.needSnapshot()).isFalse();
        assertThat(engine.anchor(service, SOURCE).prunedThroughSeq()).isEqualTo(2L);
    }

    /** 启动 epoch 通告：新 epoch 立即重置并进入快照对齐；回退通告返回 false。 */
    @Test
    void resetForNewEpochHandlesAnnouncementAndRejectsRollback() {
        ApSyncCoordinator coordinator = new ApSyncCoordinator(engine, RegistryConfig.defaults(), clock);
        primeAnchor(engine, SOURCE_EPOCH, 0L);
        assertThat(coordinator.receive(event(SOURCE_EPOCH, 1L)))
                .isEqualTo(ApSyncCoordinator.ReceiveOutcome.APPLIED);
        assertThat(coordinator.resetForNewEpoch(SOURCE, service, SOURCE_EPOCH + 1L)).isTrue();
        assertThat(coordinator.status(SOURCE, service).state()).isEqualTo(SyncState.SNAPSHOT_SYNCING);
        assertThat(coordinator.resetForNewEpoch(SOURCE, service, SOURCE_EPOCH)).isFalse();
    }

    /** 简化测试用传输实现：其余方法默认返回 null。 */
    private static class RecordingTransport implements SyncTransport {
        @Override
        public SyncBatch pullChanges(String peer, PullChangesCommand command) {
            return null;
        }

        @Override
        public InternalApSnapshot fetchInternalSnapshot(String peer, ServiceKey serviceKey, String sourceNodeId) {
            return null;
        }

        @Override
        public ServiceDigestResult serviceDigest(String peer, ServiceKey serviceKey) {
            return null;
        }

        @Override
        public EpochAnnounceAck announceEpoch(String peer, EpochAnnouncement announcement) {
            return null;
        }
    }
}

