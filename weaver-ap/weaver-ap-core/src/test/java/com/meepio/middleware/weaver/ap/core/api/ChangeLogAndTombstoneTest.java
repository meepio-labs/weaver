package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.core.changelog.OriginChangeLog;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 变更日志保留与墓碑 GC 闭环单测：覆盖时间/条数截断、截断后拉取返回 truncated、
 * 本地墓碑跟随水位清理，以及接收端依据源端 prunedThroughSeq 清理墓碑。
 */
class ChangeLogAndTombstoneTest {
    /** 本节点 ID。 */
    private static final String NODE = "node-a";
    /** 本节点 epoch。 */
    private static final long EPOCH = 10L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("catalog");

    /** 使用指定配置构造被测 AP 引擎。 */
    private ApEngine engine(RegistryConfig config) {
        return new ApEngine(NODE, EPOCH, config, clock, null);
    }

    /** 验证时间窗口截断：过期日志与对应墓碑一起清理，拉取已截断区间返回 truncated 与水位。 */
    @Test
    void timeRetentionPrunesLogAndTombstoneTogetherAndSignalsTruncation() {
        RegistryConfig config = RegistryConfig.builder().logRetentionMs(1_000L).build();
        ApEngine engine = engine(config);
        SessionInfo session = engine.openSession();
        InstanceRegistration firstReg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRegistration secondReg = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        InstanceKey firstKey = firstReg.instanceKey();
        engine.register(session.sessionId(), firstReg);
        engine.deregister(session.sessionId(), firstKey);
        assertThat(engine.record(firstKey).deleted()).isTrue();

        clock.advance(2_000L);
        engine.register(session.sessionId(), secondReg);

        assertThat(engine.record(firstKey)).isNull();
        assertThat(engine.record(secondReg.instanceKey())).isNotNull();
        assertThat(engine.anchor(service, NODE).prunedThroughSeq()).isEqualTo(2L);

        OriginChangeLog.PullResult truncated = engine.pullOrigin(service, 0L, 10);
        assertThat(truncated.truncated()).isTrue();
        assertThat(truncated.prunedThroughSeq()).isEqualTo(2L);

        OriginChangeLog.PullResult incremental = engine.pullOrigin(service, 2L, 10);
        assertThat(incremental.truncated()).isFalse();
        assertThat(incremental.events()).hasSize(1);
        assertThat(incremental.events().get(0).seq()).isEqualTo(3L);
    }

    /** 验证条数阈值截断：从最旧开始裁剪，墓碑仅在自身 seq 落入水位后才被清理。 */
    @Test
    void countThresholdTruncatesOldestAndTombstonesFollowWatermark() {
        RegistryConfig config = RegistryConfig.builder().logMaxEntriesPerService(2L).build();
        ApEngine engine = engine(config);
        SessionInfo session = engine.openSession();
        InstanceRegistration firstReg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRegistration secondReg = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        InstanceRegistration thirdReg = InstanceFixtures.registration(service, "10.0.0.3", 8080);
        InstanceKey firstKey = firstReg.instanceKey();
        engine.register(session.sessionId(), firstReg);   // seq 1
        engine.deregister(session.sessionId(), firstKey); // seq 2 tombstone
        engine.register(session.sessionId(), secondReg);  // seq 3 -> trims seq 1
        assertThat(engine.anchor(service, NODE).prunedThroughSeq()).isEqualTo(1L);
        assertThat(engine.record(firstKey)).isNotNull();
        assertThat(engine.record(firstKey).deleted()).isTrue();

        engine.register(session.sessionId(), thirdReg);   // seq 4 -> trims seq 2 (tombstone)
        assertThat(engine.anchor(service, NODE).prunedThroughSeq()).isEqualTo(2L);
        assertThat(engine.record(firstKey)).isNull();
        assertThat(engine.originLogView(service).size()).isEqualTo(2);
    }

    /** 验证接收端墓碑 GC：源端下发更大 prunedThroughSeq 后本地墓碑被清理，重复/跨 epoch 水位被拒绝。 */
    @Test
    void receiverGcClosesTombstoneLoopWithPrunedThroughSeq() {
        RegistryConfig config = RegistryConfig.defaults();
        ApEngine engine = engine(config);
        InstanceRegistration reg = InstanceFixtures.registration(service, "10.0.0.9", 8080);
        InstanceKey key = reg.instanceKey();

        InstanceRecord remoteRecord = InstanceRecord.registered(key, "inst-b", "node-b", 7L, 1L, "sess-b",
                reg, EventVersion.of(3_000_000L, 0L, "node-b", false), 3_000_000L);
        InstanceRecord remoteTombstone = remoteRecord.asTombstone(2L,
                EventVersion.of(3_000_000L, 1L, "node-b", true), DeleteReason.CLIENT_DEREGISTER);
        ChangeEvent event1 = ChangeEvent.forRecord("node-b", 7L, 1L, ChangeType.REGISTER, remoteRecord);
        ChangeEvent event2 = ChangeEvent.forRecord("node-b", 7L, 2L, ChangeType.DEREGISTER, remoteTombstone);

        assertThat(engine.applyRemoteChange(event1)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.applyRemoteChange(event2)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key).deleted()).isTrue();

        assertThat(engine.applyPrunedThroughSeq(service, "node-b", 7L, 2L)).isTrue();
        assertThat(engine.record(key)).isNull();
        assertThat(engine.anchor(service, "node-b").prunedThroughSeq()).isEqualTo(2L);

        assertThat(engine.applyPrunedThroughSeq(service, "node-b", 7L, 2L)).isFalse();
        assertThat(engine.applyPrunedThroughSeq(service, "node-b", 6L, 3L)).isFalse();
    }
}
