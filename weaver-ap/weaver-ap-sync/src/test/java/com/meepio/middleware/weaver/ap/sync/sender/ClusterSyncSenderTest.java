package com.meepio.middleware.weaver.ap.sync.sender;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ClusterSyncSender} 单测：覆盖本地 origin 日志批量推送、发送游标推进、推送失败重试并标记待补拉、
 * 慢 peer 队列溢出丢弃积压并发送截断控制批次，以及下线对端后的状态清理。
 */
class ClusterSyncSenderTest {
    /** 本地节点 ID。 */
    private static final String LOCAL_NODE = "node-a";
    /** 本地 epoch。 */
    private static final long LOCAL_EPOCH = 10L;
    /** 对端节点 ID。 */
    private static final String PEER = "node-b";
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");

    /** 构造一个带指定配置、已注册 count 个实例的引擎。 */
    private ApEngine engineWithRegistrations(RegistryConfig config, int count) {
        ApEngine engine = new ApEngine(LOCAL_NODE, LOCAL_EPOCH, config, clock, null);
        String sessionId = engine.openSession().sessionId();
        for (int i = 0; i < count; i++) {
            InstanceRegistration reg = InstanceFixtures.registration(service, "10.0.0." + (i + 1), 8080 + i);
            engine.register(sessionId, reg);
        }
        return engine;
    }

    /** 正常推送：本地 origin 日志事件被批量封装并发送，第二次推进空闲。 */
    @Test
    void pumpSendsLocalOriginEventsAndAdvancesCursor() {
        RegistryConfig config = RegistryConfig.defaults();
        ApEngine engine = engineWithRegistrations(config, 2);
        ClusterSyncSender sender = new ClusterSyncSender(engine, config, clock);
        RecordingTransport transport = new RecordingTransport();

        ClusterSyncSender.PumpOutcome outcome = sender.pump(PEER, service, transport);

        assertThat(outcome).isEqualTo(ClusterSyncSender.PumpOutcome.SENT);
        assertThat(transport.pushed).hasSize(1);
        SyncBatch batch = transport.pushed.get(0);
        assertThat(batch.sourceNodeId()).isEqualTo(LOCAL_NODE);
        assertThat(batch.epoch()).isEqualTo(LOCAL_EPOCH);
        assertThat(batch.truncated()).isFalse();
        assertThat(batch.events()).hasSize(2);
        assertThat(batch.events().get(0).seq()).isEqualTo(1L);
        assertThat(batch.events().get(1).seq()).isEqualTo(2L);
        assertThat(sender.sentSeq(PEER, service)).isEqualTo(2L);
        assertThat(sender.isRepairPending(PEER, service)).isFalse();

        // 没有新增变更时再次推进：IDLE，不重复发送。
        assertThat(sender.pump(PEER, service, transport)).isEqualTo(ClusterSyncSender.PumpOutcome.IDLE);
        assertThat(transport.pushed).hasSize(1);
    }

    /** 推送失败：批次保留在队列头等待下次重试，并标记待补拉让摘要/快照兜底。 */
    @Test
    void pushFailureKeepsBatchForRetryAndMarksRepairPending() {
        RegistryConfig config = RegistryConfig.defaults();
        ApEngine engine = engineWithRegistrations(config, 1);
        ClusterSyncSender sender = new ClusterSyncSender(engine, config, clock);
        RecordingTransport transport = new RecordingTransport();
        transport.accept = false;

        assertThat(sender.pump(PEER, service, transport))
                .isEqualTo(ClusterSyncSender.PumpOutcome.PUSH_FAILED);
        assertThat(sender.isRepairPending(PEER, service)).isTrue();
        assertThat(sender.sentSeq(PEER, service)).isEqualTo(1L);
        assertThat(transport.pushed).isEmpty();

        // 传输恢复后重试：同一批次被成功发送，不丢失事件。
        transport.accept = true;
        assertThat(sender.pump(PEER, service, transport)).isEqualTo(ClusterSyncSender.PumpOutcome.SENT);
        assertThat(transport.pushed).hasSize(1);
        assertThat(transport.pushed.get(0).events()).hasSize(1);
        assertThat(transport.pushed.get(0).events().get(0).seq()).isEqualTo(1L);
        // 待补拉标记由摘要修复成功后显式清除。
        assertThat(sender.isRepairPending(PEER, service)).isTrue();
        sender.clearRepairPending(PEER, service);
        assertThat(sender.isRepairPending(PEER, service)).isFalse();
    }

    /** 慢 peer 队列溢出：丢弃积压、标记待补拉并发送 truncated=true 控制批次促使对端升级快照。 */
    @Test
    void queueOverflowDropsBacklogMarksRepairAndEmitsTruncatedBatch() {
        RegistryConfig config = RegistryConfig.builder()
                .clusterSyncPeerQueueCapacity(1)
                .clusterSyncBatchMaxEvents(1)
                .build();
        ApEngine engine = engineWithRegistrations(config, 3);
        ClusterSyncSender sender = new ClusterSyncSender(engine, config, clock);
        RecordingTransport transport = new RecordingTransport();
        // 第一次发送失败：批次留在队列中占满容量（容量=1）。
        transport.accept = false;
        assertThat(sender.pump(PEER, service, transport))
                .isEqualTo(ClusterSyncSender.PumpOutcome.PUSH_FAILED);

        // 第二次推进：队列已满触发丢弃积压 + 生成截断控制批次；本次推送成功。
        transport.accept = true;
        ClusterSyncSender.PumpOutcome outcome = sender.pump(PEER, service, transport);

        assertThat(outcome).isEqualTo(ClusterSyncSender.PumpOutcome.QUEUE_FULL_DROPPED);
        assertThat(sender.isRepairPending(PEER, service)).isTrue();
        assertThat(sender.sentSeq(PEER, service)).isEqualTo(3L);
        assertThat(transport.pushed).hasSize(1);
        SyncBatch truncatedBatch = transport.pushed.get(0);
        assertThat(truncatedBatch.truncated()).isTrue();
        assertThat(truncatedBatch.events()).isEmpty();
        assertThat(truncatedBatch.latestSeq()).isEqualTo(3L);
    }

    /** 下线对端：清理其全部游标与待补拉标记。 */
    @Test
    void removePeerClearsCursorAndPendingRepairMarker() {
        RegistryConfig config = RegistryConfig.defaults();
        ApEngine engine = engineWithRegistrations(config, 1);
        ClusterSyncSender sender = new ClusterSyncSender(engine, config, clock);
        RecordingTransport transport = new RecordingTransport();
        transport.accept = false;
        sender.pump(PEER, service, transport);
        assertThat(sender.isRepairPending(PEER, service)).isTrue();
        assertThat(sender.pendingRepairKeys()).hasSize(1);

        sender.removePeer(PEER);

        assertThat(sender.sentSeq(PEER, service)).isZero();
        assertThat(sender.isRepairPending(PEER, service)).isFalse();
        assertThat(sender.pendingRepairKeys()).isEmpty();
    }

    /** 简化同步传输替身：记录推送批次，并按 accept 开关模拟对端接收成功/失败。 */
    private static final class RecordingTransport implements SyncTransport {
        /** 是否接受推送批次。 */
        boolean accept = true;
        /** 收到的推送批次记录。 */
        final List<SyncBatch> pushed = new ArrayList<SyncBatch>();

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

        @Override
        public boolean pushBatch(String peer, SyncBatch batch) {
            if (!accept) {
                return false;
            }
            pushed.add(batch);
            return true;
        }
    }
}

