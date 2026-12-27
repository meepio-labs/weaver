package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AP 引擎 source scope 生命周期单测：覆盖源下线驱逐（本地墓碑、不写 origin log、
 * 不动 anchor）、单源快照安装（替换 scope、清理本地墓碑、防 epoch 回退）以及
 * bootstrap 快照保留本地状态。
 */
class ApEngineSourceLifecycleTest {
    /** 本地节点 ID。 */
    private static final String LOCAL_NODE = "node-a";
    /** 本地 epoch。 */
    private static final long LOCAL_EPOCH = 10L;
    /** 远端源节点 ID。 */
    private static final String REMOTE = "node-b";

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine(LOCAL_NODE, LOCAL_EPOCH, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("pay");

    /** 构造远端注册事件。 */
    private static ChangeEvent remoteRegister(InstanceRegistration reg, String source, long epoch, long seq) {
        InstanceRecord record = InstanceRecord.registered(reg.instanceKey(), "inst-" + seq, source, epoch, seq,
                "session-" + seq, reg, EventVersion.of(2_000_000L + seq, 0L, source, false), 2_000_000L + seq);
        return ChangeEvent.forRecord(source, epoch, seq, ChangeType.REGISTER, record);
    }

    /** 构造只含指定源的内部快照。 */
    private static InternalApSnapshot snapshot(ServiceKey service, String source, long epoch, long appliedSeq,
                                               InstanceRecord... records) {
        PersistentMap<com.meepio.middleware.weaver.ap.model.instance.InstanceKey, InstanceRecord> map =
                PersistentMap.empty();
        for (InstanceRecord record : records) {
            map = map.put(record.key(), record);
        }
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(source, new SourceAnchor(source, epoch, appliedSeq, 0L));
        return new InternalApSnapshot(service, 1L, map, PersistentMap.empty(), anchors, 1_000_000L);
    }

    /** 源下线驱逐：远端临时实例转本地 SOURCE_DOWN 墓碑，不写 origin log，不推进 anchor。 */
    @Test
    void evictSourceTurnsRemoteEphemeralIntoTombstoneWithoutTouchingOriginLogOrAnchor() {
        InstanceRegistration reg1 = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRegistration reg2 = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        assertThat(engine.applyRemoteChange(remoteRegister(reg1, REMOTE, 7L, 1L))).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.applyRemoteChange(remoteRegister(reg2, REMOTE, 7L, 2L))).isEqualTo(ApplyResult.APPLIED);
        long originSeqBefore = engine.originLogView(service).latestSeq();
        long appliedSeqBefore = engine.anchor(service, REMOTE).appliedSeq();

        int evicted = engine.evictSource(service, REMOTE, 7L);

        assertThat(evicted).isEqualTo(2);
        InstanceRecord tomb1 = engine.record(reg1.instanceKey());
        assertThat(tomb1.deleted()).isTrue();
        assertThat(tomb1.deleteReason()).isEqualTo(DeleteReason.SOURCE_DOWN);
        assertThat(tomb1.eventVersion().tombstone()).isTrue();
        assertThat(tomb1.sourceNodeId()).isEqualTo(REMOTE);
        assertThat(tomb1.epoch()).isEqualTo(7L);
        // 不写源日志、不分配 origin seq，也不改变源 anchor 的应用位。
        assertThat(engine.originLogView(service).latestSeq()).isEqualTo(originSeqBefore);
        assertThat(engine.anchor(service, REMOTE).appliedSeq()).isEqualTo(appliedSeqBefore);
        // 重复驱逐幂等，不会再次生成墓碑。
        assertThat(engine.evictSource(service, REMOTE, 7L)).isZero();
        // epoch 不匹配（源已重启到更大 epoch）时旧驱逐被拒绝。
        assertThat(engine.evictSource(service, REMOTE, 6L)).isZero();
    }

    /** 安装单源快照会替换该 source 全部记录并清除本地 SOURCE_DOWN 墓碑，其他 source/本地数据不受影响。 */
    @Test
    void installSourceSnapshotReplacesScopeAndClearsLocalEvictionTombstones() {
        // 本地注册一个实例，验证 source scope 安装不会覆盖本地数据。
        SessionInfo session = engine.openSession();
        InstanceRegistration localReg = InstanceFixtures.registration(service, "10.0.0.9", 9000);
        engine.register(session.sessionId(), localReg);
        // 远端源旧实例 + 驱逐墓碑。
        InstanceRegistration remoteReg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        assertThat(engine.applyRemoteChange(remoteRegister(remoteReg, REMOTE, 7L, 1L))).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.evictSource(service, REMOTE, 7L)).isEqualTo(1);
        assertThat(engine.record(remoteReg.instanceKey()).deleted()).isTrue();

        // 对端快照中远端源以更大 epoch 恢复并携带活实例。
        InstanceRegistration recovered = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        InstanceRecord recoveredRecord = InstanceRecord.registered(recovered.instanceKey(), "inst-new", REMOTE, 8L, 1L,
                "session-new", recovered, EventVersion.of(3_000_000L, 0L, REMOTE, false), 3_000_000L);
        InternalApSnapshot incoming = snapshot(service, REMOTE, 8L, 1L, recoveredRecord);

        assertThat(engine.installSourceSnapshot(service, REMOTE, incoming)).isTrue();

        // 旧 source 的墓碑被整源替换清除，新快照实例生效。
        assertThat(engine.record(remoteReg.instanceKey())).isNull();
        assertThat(engine.record(recovered.instanceKey())).isNotNull();
        assertThat(engine.anchor(service, REMOTE).epoch()).isEqualTo(8L);
        // 本地实例仍然存在。
        assertThat(engine.record(localReg.instanceKey())).isNotNull();
    }

    /** 单源快照安装拒绝 epoch 回退，避免新 epoch 的旧数据复活。 */
    @Test
    void installSourceSnapshotRejectsEpochRollback() {
        InstanceRegistration reg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        assertThat(engine.applyRemoteChange(remoteRegister(reg, REMOTE, 8L, 1L))).isEqualTo(ApplyResult.APPLIED);
        InternalApSnapshot stale = snapshot(service, REMOTE, 7L, 1L);
        assertThat(engine.installSourceSnapshot(service, REMOTE, stale)).isFalse();
        assertThat(engine.anchor(service, REMOTE).epoch()).isEqualTo(8L);
    }

    /** bootstrap 快照只合并远端源，严格保留本地源记录与本地 anchor。 */
    @Test
    void installBootstrapSnapshotPreservesLocalSourceState() {
        SessionInfo session = engine.openSession();
        InstanceRegistration localReg = InstanceFixtures.registration(service, "10.0.0.9", 9000);
        engine.register(session.sessionId(), localReg);
        long localSeqBefore = engine.anchor(service, LOCAL_NODE).appliedSeq();

        InstanceRegistration remoteReg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRecord remoteRecord = InstanceRecord.registered(remoteReg.instanceKey(), "inst-r", REMOTE, 7L, 1L,
                "session-r", remoteReg, EventVersion.of(3_000_000L, 0L, REMOTE, false), 3_000_000L);
        InternalApSnapshot bootstrap = snapshot(service, REMOTE, 7L, 1L, remoteRecord);

        assertThat(engine.installBootstrapSnapshot(service, bootstrap)).isTrue();
        assertThat(engine.record(localReg.instanceKey())).isNotNull();
        assertThat(engine.anchor(service, LOCAL_NODE).appliedSeq()).isEqualTo(localSeqBefore);
        assertThat(engine.record(remoteReg.instanceKey())).isNotNull();
        assertThat(engine.anchor(service, REMOTE).appliedSeq()).isEqualTo(1L);
    }
}

