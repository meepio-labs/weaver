package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AP 引擎多节点同步单测：覆盖 (epoch,seq) 连续校验、新 epoch 重置、
 * HLC LWW 冲突与墓碑平局裁决、健康翻转与远端探测状态失效、不可变快照发布。
 */
class ApEngineSyncTest {
    /** 本节点 ID。 */
    private static final String LOCAL_NODE = "node-a";
    /** 本节点 epoch。 */
    private static final long LOCAL_EPOCH = 10L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine(LOCAL_NODE, LOCAL_EPOCH, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("inventory");
    /** 测试注册请求。 */
    private final InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.5", 8080);
    /** 测试实例键。 */
    private final InstanceKey key = registration.instanceKey();

    /** 构造一个指定源节点、epoch、seq 与 HLC 物理时间的注册变更事件。 */
    private static ChangeEvent registerEvent(InstanceRegistration reg, String source, long epoch, long seq,
                                             long physicalMs) {
        InstanceRecord record = InstanceRecord.registered(reg.instanceKey(), "inst-" + source + "-" + seq, source,
                epoch, seq, "session-" + source, reg, EventVersion.of(physicalMs, 0L, source, false), physicalMs);
        return ChangeEvent.forRecord(source, epoch, seq, ChangeType.REGISTER, record);
    }

    /** 验证同一 source epoch 下必须连续应用：重复 seq 忽略、跳号报 GAP、旧 epoch 丢弃、新 epoch 要求重置。 */
    @Test
    void remoteChangesMustBeContiguousPerSourceEpoch() {
        ChangeEvent event1 = registerEvent(registration, "node-b", 7L, 1L, 2_000_000L);
        InstanceRegistration reg2 = InstanceFixtures.registration(service, "10.0.0.6", 8080);
        ChangeEvent event2 = registerEvent(reg2, "node-b", 7L, 2L, 2_000_001L);
        ChangeEvent event3 = registerEvent(InstanceFixtures.registration(service, "10.0.0.7", 8080),
                "node-b", 7L, 3L, 2_000_002L);

        assertThat(engine.applyRemoteChange(event1)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key)).isNotNull();
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isEqualTo(1L);
        assertThat(engine.apRev(service)).isEqualTo(1L);

        assertThat(engine.applyRemoteChange(event1)).isEqualTo(ApplyResult.DUPLICATE_SEQ);
        assertThat(engine.applyRemoteChange(event3)).isEqualTo(ApplyResult.GAP_DETECTED);
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isEqualTo(1L);

        assertThat(engine.applyRemoteChange(event2)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isEqualTo(2L);
        assertThat(engine.apRev(service)).isEqualTo(2L);

        ChangeEvent oldEpoch = registerEvent(registration, "node-b", 6L, 9L, 2_000_003L);
        assertThat(engine.applyRemoteChange(oldEpoch)).isEqualTo(ApplyResult.OLD_EPOCH);

        ChangeEvent newEpoch = registerEvent(registration, "node-b", 8L, 1L, 2_000_004L);
        assertThat(engine.applyRemoteChange(newEpoch)).isEqualTo(ApplyResult.NEW_EPOCH_REQUIRED);
    }

    /** 验证新 epoch 重置会清空该源旧状态并重置 anchor，之后可接受新基线流；重复同 epoch 重置返回 false。 */
    @Test
    void newEpochResetClearsOldSourceStateThenAcceptsBaselineStream() {
        ChangeEvent oldEpochEvent = registerEvent(registration, "node-b", 7L, 1L, 2_000_000L);
        assertThat(engine.applyRemoteChange(oldEpochEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key)).isNotNull();

        assertThat(engine.resetSourceForNewEpoch(service, "node-b", 8L)).isTrue();
        assertThat(engine.record(key)).isNull();
        assertThat(engine.anchor(service, "node-b").epoch()).isEqualTo(8L);
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isZero();

        assertThat(engine.resetSourceForNewEpoch(service, "node-b", 8L)).isFalse();

        ChangeEvent baseline = registerEvent(registration, "node-b", 8L, 1L, 2_000_005L);
        assertThat(engine.applyRemoteChange(baseline)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key).sourceNodeId()).isEqualTo("node-b");
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isEqualTo(1L);
    }

    /** 验证 LWW：旧事件版本被忽略且 anchor 仍推进；更新版本覆盖；同版本下墓碑（删除标记位）胜出。 */
    @Test
    void lwwConflictKeepsNewerEventVersionAndTombstoneBreaksCompleteTie() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(engine.record(key).sourceNodeId()).isEqualTo(LOCAL_NODE);

        ChangeEvent olderRemote = registerEvent(registration, "node-b", 7L, 1L, 999_999L);
        assertThat(engine.applyRemoteChange(olderRemote)).isEqualTo(ApplyResult.IGNORED_LWW);
        assertThat(engine.record(key).sourceNodeId()).isEqualTo(LOCAL_NODE);
        assertThat(engine.anchor(service, "node-b").appliedSeq()).isEqualTo(1L);
        assertThat(engine.apRev(service)).isEqualTo(1L);

        ChangeEvent newerRemote = registerEvent(registration, "node-c", 9L, 1L, 1_000_001L);
        assertThat(engine.applyRemoteChange(newerRemote)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key).sourceNodeId()).isEqualTo("node-c");
        assertThat(engine.apRev(service)).isEqualTo(2L);

        InstanceRecord tieTombstone = engine.record(key).asTombstone(1L,
                EventVersion.of(1_000_001L, 0L, "node-c", true), DeleteReason.CLIENT_DEREGISTER);
        ChangeEvent tieEvent = ChangeEvent.forRecord("node-d", 9L, 1L, ChangeType.DEREGISTER, tieTombstone);
        assertThat(engine.applyRemoteChange(tieEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.apRev(service)).isEqualTo(3L);
    }

    /** 验证健康翻转只在真实状态变化时产生事件；远端探测节点的 UNHEALTHY 在该源新 epoch 重置后失效。 */
    @Test
    void healthOverlayFlipsOnTransitionAndRemoteProbeStateExpiresWithEpoch() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);
        assertThat(engine.probeHealth(service, key, HealthStatus.HEALTHY)).isFalse();
        assertThat(engine.apRev(service)).isEqualTo(1L);

        assertThat(engine.probeHealth(service, key, HealthStatus.UNHEALTHY)).isTrue();
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(engine.apRev(service)).isEqualTo(2L);
        assertThat(engine.anchor(service, LOCAL_NODE).appliedSeq()).isEqualTo(2L);

        assertThat(engine.probeHealth(service, key, HealthStatus.UNHEALTHY)).isFalse();
        assertThat(engine.apRev(service)).isEqualTo(2L);
        assertThat(engine.anchor(service, LOCAL_NODE).appliedSeq()).isEqualTo(2L);

        assertThat(engine.probeHealth(service, key, HealthStatus.HEALTHY)).isTrue();
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
        assertThat(engine.apRev(service)).isEqualTo(3L);

        HealthRecord remoteUnhealthy = HealthRecord.of(key, "node-b", HealthStatus.UNHEALTHY,
                Hlc.of(2_000_000L, 0L, "node-b"), 7L, 1L);
        ChangeEvent healthEvent = ChangeEvent.forHealth("node-b", 7L, 1L, remoteUnhealthy);
        assertThat(engine.applyRemoteChange(healthEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(engine.apRev(service)).isEqualTo(4L);

        assertThat(engine.resetSourceForNewEpoch(service, "node-b", 8L)).isTrue();
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
    }

    /** 验证快照发布为新对象但共享旧不可变视图：捕获后继续注册不会改变旧快照内容。 */
    @Test
    void snapshotCapturePublishesNewImmutablePointerWithoutMutatingOldSnapshot() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);
        InternalApSnapshot first = engine.captureInternalSnapshot(service);

        InstanceRegistration secondReg = InstanceFixtures.registration(service, "10.0.0.6", 8080);
        engine.register(session.sessionId(), secondReg);
        InternalApSnapshot second = engine.captureInternalSnapshot(service);

        assertThat(first).isNotSameAs(second);
        assertThat(first.records().size()).isEqualTo(1);
        assertThat(second.records().size()).isEqualTo(2);
        assertThat(first.apRev()).isEqualTo(1L);
        assertThat(second.apRev()).isEqualTo(2L);
        assertThat(first.records().get(key)).isNotNull();
        assertThat(first.records().get(secondReg.instanceKey())).isNull();
    }
}
