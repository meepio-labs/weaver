package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.session.SessionState;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * AP 引擎会话生命周期单测：覆盖 Resume token 轮换与降级新建、宽限期清理、
 * 宽限期内重连撤销、宽限期后扫描仍清理，以及 TTL 慢路径兜底与心跳校验。
 */
class ApEngineSessionTest {
    /** 本节点 ID。 */
    private static final String NODE = "node-a";
    /** 本节点 epoch。 */
    private static final long EPOCH = 10L;

    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine(NODE, EPOCH, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("pay");
    /** 测试注册请求。 */
    private final InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.2", 9090);

    /** 验证 resume 成功会轮换 token；旧 token 再续租失败时按协议新建会话（resumed=false）。 */
    @Test
    void resumeRotatesTokenAndOldTokenFallsBackToNewSession() {
        SessionInfo session = engine.openSession();
        String originalToken = session.resumeToken();
        engine.register(session.sessionId(), registration);
        engine.disconnectSession(session.sessionId());

        clock.advance(1_000L);
        HelloResult resumed = engine.hello(session.sessionId(), originalToken);
        assertThat(resumed.resumed()).isTrue();
        assertThat(resumed.session().sessionId()).isEqualTo(session.sessionId());
        assertThat(resumed.session().state()).isEqualTo(SessionState.ACTIVE);
        assertThat(resumed.session().resumeToken()).isNotEqualTo(originalToken);

        engine.disconnectSession(session.sessionId());
        HelloResult staleToken = engine.hello(session.sessionId(), originalToken);
        assertThat(staleToken.resumed()).isFalse();
        assertThat(staleToken.session().sessionId()).isNotEqualTo(session.sessionId());
        assertThat(staleToken.session().state()).isEqualTo(SessionState.ACTIVE);
    }

    /** 验证宽限期 3s 边界：2.999s 不清理，3.001s 清理并生成 SESSION_GRACE_EXPIRED 墓碑。 */
    @Test
    void disconnectGraceExpiryDeletesInstancesWithTombstone() {
        SessionInfo session = engine.openSession();
        InstanceKey key = registration.instanceKey();
        engine.register(session.sessionId(), registration);
        engine.disconnectSession(session.sessionId());

        clock.advance(2_999L);
        assertThat(engine.expireDisconnectGrace()).isZero();
        assertThat(engine.record(key).deleted()).isFalse();

        clock.advance(2L);
        assertThat(engine.expireDisconnectGrace()).isEqualTo(1);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.record(key).deleteReason()).isEqualTo(DeleteReason.SESSION_GRACE_EXPIRED);
        assertThat(engine.session(session.sessionId())).isNull();
        assertThat(engine.apRev(service)).isEqualTo(2L);
    }

    /** 验证宽限期内 resume 成功会取消延迟删除，之后不再清理实例。 */
    @Test
    void resumeWithinGraceCancelsDeferredDeletion() {
        SessionInfo session = engine.openSession();
        InstanceKey key = registration.instanceKey();
        engine.register(session.sessionId(), registration);
        engine.disconnectSession(session.sessionId());

        clock.advance(2_000L);
        assertThat(engine.hello(session.sessionId(), session.resumeToken()).resumed()).isTrue();

        clock.advance(10_000L);
        assertThat(engine.expireDisconnectGrace()).isZero();
        assertThat(engine.record(key).deleted()).isFalse();
    }

    /** 验证宽限期已过时 resume 返回失败，但会话由 grace 扫描器认领并正常清理旧实例。 */
    @Test
    void resumeAfterGraceStillLetsGraceScannerDeleteOldInstances() {
        SessionInfo session = engine.openSession();
        InstanceKey key = registration.instanceKey();
        engine.register(session.sessionId(), registration);
        engine.disconnectSession(session.sessionId());

        clock.advance(3_001L);
        HelloResult result = engine.hello(session.sessionId(), session.resumeToken());
        assertThat(result.resumed()).isFalse();

        assertThat(engine.expireDisconnectGrace()).isEqualTo(1);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.record(key).deleteReason()).isEqualTo(DeleteReason.SESSION_GRACE_EXPIRED);
    }

    /** 验证 TTL 慢路径基于最近心跳判断：持续心跳不清理，停止心跳超过 TTL 后清理。 */
    @Test
    void slowPathTtlUsesLastHeartbeatInstant() {
        SessionInfo session = engine.openSession();
        InstanceKey key = registration.instanceKey();
        engine.register(session.sessionId(), registration);

        clock.advance(15_000L);
        assertThat(engine.expireSessionTtl()).isZero();

        clock.advance(10_000L);
        engine.heartbeat(session.sessionId(), Collections.singletonList(key));
        clock.advance(10_000L);
        assertThat(engine.expireSessionTtl()).isZero();

        clock.advance(5_001L);
        assertThat(engine.expireSessionTtl()).isEqualTo(1);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.record(key).deleteReason()).isEqualTo(DeleteReason.SESSION_TTL_EXPIRED);
        assertThat(engine.session(session.sessionId())).isNull();
    }

    /** 验证未知/非活跃会话心跳被拒绝为 SESSION_EXPIRED。 */
    @Test
    void heartbeatOnUnknownSessionIsRejected() {
        assertThatThrownBy(() -> engine.heartbeat("missing-session",
                Collections.<InstanceKey>emptyList()))
                .isInstanceOf(RegistryException.class)
                .extracting(e -> ((RegistryException) e).code())
                .isEqualTo(ErrorCode.SESSION_EXPIRED);
    }

    /**
     * 回归用例：实例在最后心跳之后发生元数据更新，TTL 扫描必须用扫描时刻新 HLC 才能条件删除，
     * 否则实例事件版本更新会导致删除被跳过、会话移除后实例永久泄漏。
     */
    @Test
    void slowPathTtlStillDeletesInstanceUpdatedAfterLastHeartbeat() {
        SessionInfo session = engine.openSession();
        InstanceKey key = registration.instanceKey();
        engine.register(session.sessionId(), registration);

        clock.advance(1_000L);
        engine.register(session.sessionId(), InstanceFixtures.withMetadata(registration, "env", "prod"));

        clock.advance(16_001L);
        assertThat(engine.expireSessionTtl()).isEqualTo(1);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.record(key).deleteReason()).isEqualTo(DeleteReason.SESSION_TTL_EXPIRED);
        assertThat(engine.session(session.sessionId())).isNull();
    }
}
