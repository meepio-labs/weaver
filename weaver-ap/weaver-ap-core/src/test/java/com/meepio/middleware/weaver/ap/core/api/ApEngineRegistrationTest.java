package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.core.instance.RegisterOutcome;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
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
 * AP 引擎注册链路单测：覆盖注册幂等、元数据更新、注销墓碑、旧宽限墓碑不误删新注册、
 * 心跳纯续租以及缺失实例回报。
 */
class ApEngineRegistrationTest {
    /** 本节点 ID。 */
    private static final String NODE = "node-a";
    /** 本节点 epoch。 */
    private static final long EPOCH = 10L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine(NODE, EPOCH, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");

    /** 构造标准测试注册请求。 */
    private InstanceRegistration registration() {
        return InstanceFixtures.registration(service, "10.0.0.1", 8080);
    }

    /** 验证：相同内容重复注册幂等不分配 seq；心跳纯续租不推进 apRev 与 anchor。 */
    @Test
    void registerIsIdempotentAndHeartbeatNeverAllocatesSeqOrApRev() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = registration();
        InstanceKey key = reg.instanceKey();

        RegisterOutcome first = engine.register(session.sessionId(), reg);
        assertThat(first.idempotent()).isFalse();
        assertThat(first.metadataUpdated()).isFalse();
        assertThat(first.record().seq()).isEqualTo(1L);
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(engine.anchor(service, NODE).appliedSeq()).isEqualTo(1L);

        RegisterOutcome second = engine.register(session.sessionId(), reg);
        assertThat(second.idempotent()).isTrue();
        assertThat(second.producedEvent()).isFalse();
        assertThat(engine.record(key).seq()).isEqualTo(1L);
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(engine.anchor(service, NODE).appliedSeq()).isEqualTo(1L);

        clock.advance(1_000L);
        HeartbeatResult heartbeat = engine.heartbeat(session.sessionId(),
                java.util.Collections.singletonList(key));
        assertThat(heartbeat.hasMissing()).isFalse();
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(engine.anchor(service, NODE).appliedSeq()).isEqualTo(1L);
        assertThat(engine.record(key).seq()).isEqualTo(1L);
    }

    /** 验证：同归属但内容变化时走 METADATA_UPDATE 并分配新 seq。 */
    @Test
    void metadataChangeProducesMetadataUpdateEvent() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = registration();
        engine.register(session.sessionId(), reg);

        InstanceRegistration updated = InstanceFixtures.withMetadata(reg, "lane", "blue");
        RegisterOutcome outcome = engine.register(session.sessionId(), updated);

        assertThat(outcome.metadataUpdated()).isTrue();
        assertThat(outcome.record().seq()).isEqualTo(2L);
        assertThat(outcome.record().metadata()).containsEntry("lane", "blue");
        assertThat(engine.apRev(service)).isEqualTo(2L);
        assertThat(engine.anchor(service, NODE).appliedSeq()).isEqualTo(2L);
    }

    /** 验证：注销生成墓碑；再次注册覆盖墓碑并生成新 seq，重复注销返回 null。 */
    @Test
    void deregisterCreatesTombstoneAndReRegisterCreatesNewRecord() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = registration();
        InstanceKey key = reg.instanceKey();
        engine.register(session.sessionId(), reg);

        InstanceRecord tombstone = engine.deregister(session.sessionId(), key);
        assertThat(tombstone).isNotNull();
        assertThat(tombstone.deleted()).isTrue();
        assertThat(tombstone.deleteReason()).isEqualTo(DeleteReason.CLIENT_DEREGISTER);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.apRev(service)).isEqualTo(2L);
        assertThat(engine.deregister(session.sessionId(), key)).isNull();

        RegisterOutcome again = engine.register(session.sessionId(), reg);
        assertThat(again.idempotent()).isFalse();
        assertThat(again.record().deleted()).isFalse();
        assertThat(again.record().seq()).isEqualTo(3L);
    }

    /** 验证条件删除：旧会话宽限期到期的删除 HLC 早于新注册事件版本，不能误删新注册。 */
    @Test
    void oldGraceTombstoneCannotDeleteNewRegistration() {
        SessionInfo first = engine.openSession();
        InstanceRegistration reg = registration();
        InstanceKey key = reg.instanceKey();
        engine.register(first.sessionId(), reg);
        engine.disconnectSession(first.sessionId());

        clock.advance(1_000L);
        SessionInfo second = engine.openSession();
        engine.register(second.sessionId(), reg);
        assertThat(engine.apRev(service)).isEqualTo(2L);

        clock.advance(2_500L);
        int deleted = engine.expireDisconnectGrace();

        assertThat(deleted).isZero();
        assertThat(engine.record(key).deleted()).isFalse();
        assertThat(engine.record(key).sessionId()).isEqualTo(second.sessionId());
        assertThat(engine.apRev(service)).isEqualTo(2L);
    }

    /** 验证：心跳上报已注销实例时，服务端在结果中回报缺失实例键，提示 SDK 重新注册。 */
    @Test
    void heartbeatReportsMissingKeysThatAreNoLongerOwned() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = registration();
        InstanceKey key = reg.instanceKey();
        engine.register(session.sessionId(), reg);
        engine.deregister(session.sessionId(), key);

        HeartbeatResult result = engine.heartbeat(session.sessionId(),
                java.util.Collections.singletonList(key));
        assertThat(result.hasMissing()).isTrue();
        assertThat(result.missingInstanceKeys()).containsExactly(key);
    }
}
