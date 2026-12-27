package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.core.listener.ServiceChangeListener;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.session.SessionState;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AP 引擎变更监听与显式 Close 单测：
 * 覆盖 apRev 推进时的监听回调时机（幂等重注册与心跳不回调）、监听器异常隔离、
 * Close 立即按 CLIENT_CLOSE 删除（不进入宽限期）与断流宽限期行为差异。
 */
class ApEngineListenerAndCloseTest {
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
    /** 测试注册请求。 */
    private final InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.1", 8080);
    /** 测试实例键。 */
    private final InstanceKey key = registration.instanceKey();

    /** 仅记录 (service, apRev) 的测试监听器。 */
    private static final class RecordingListener implements ServiceChangeListener {
        /** 收到的变更通知列表。 */
        final List<Long> apRevs = new ArrayList<Long>();
        /** 收到的服务键列表。 */
        final List<ServiceKey> services = new ArrayList<ServiceKey>();

        @Override
        public void onServiceChanged(ServiceKey serviceKey, long apRev) {
            services.add(serviceKey);
            apRevs.add(apRev);
        }
    }

    /** 验证：真实变更推进 apRev 时通知；幂等重注册、心跳、重复健康探测不通知。 */
    @Test
    void listenerNotifiedOnlyWhenStateActuallyChanges() {
        RecordingListener listener = new RecordingListener();
        engine.addServiceChangeListener(listener);
        SessionInfo session = engine.openSession();

        engine.register(session.sessionId(), registration);
        assertThat(listener.apRevs).containsExactly(1L);
        assertThat(listener.services).containsExactly(service);

        // 幂等重注册：内容一致不分配 seq、不推进 apRev，因此不通知。
        engine.register(session.sessionId(), registration);
        assertThat(listener.apRevs).containsExactly(1L);

        // 心跳纯续租：不产生变更事件，不通知。
        engine.heartbeat(session.sessionId(), java.util.Collections.singletonList(key));
        assertThat(listener.apRevs).containsExactly(1L);

        // 元数据变化：METADATA_UPDATE 推进 apRev -> 2。
        engine.register(session.sessionId(), InstanceFixtures.withMetadata(registration, "lane", "blue"));
        assertThat(listener.apRevs).containsExactly(1L, 2L);

        // 健康翻转：UNHEALTHY 产生 HEALTH_STATUS 事件 -> 3；重复探测相同状态不通知。
        assertThat(engine.probeHealth(service, key, HealthStatus.UNHEALTHY)).isTrue();
        assertThat(listener.apRevs).containsExactly(1L, 2L, 3L);
        assertThat(engine.probeHealth(service, key, HealthStatus.UNHEALTHY)).isFalse();
        assertThat(listener.apRevs).containsExactly(1L, 2L, 3L);
        assertThat(engine.probeHealth(service, key, HealthStatus.HEALTHY)).isTrue();
        assertThat(listener.apRevs).containsExactly(1L, 2L, 3L, 4L);

        // 注销：生成墓碑并推进 apRev -> 5。
        engine.deregister(session.sessionId(), key);
        assertThat(listener.apRevs).containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    /** 验证：某个监听器抛异常时被吞掉，不影响 AP 写路径和其他监听器。 */
    @Test
    void listenerFailureIsIsolatedFromWritePathAndOtherListeners() {
        engine.addServiceChangeListener(new ServiceChangeListener() {
            @Override
            public void onServiceChanged(ServiceKey serviceKey, long apRev) {
                throw new IllegalStateException("simulated downstream failure");
            }
        });
        RecordingListener healthyListener = new RecordingListener();
        engine.addServiceChangeListener(healthyListener);
        SessionInfo session = engine.openSession();

        engine.register(session.sessionId(), registration);

        assertThat(engine.record(key)).isNotNull();
        assertThat(engine.apRev(service)).isEqualTo(1L);
        assertThat(healthyListener.apRevs).containsExactly(1L);
    }

    /** 验证：显式 Close 立即删除会话名下临时实例并生成 CLIENT_CLOSE 墓碑，不进入宽限期。 */
    @Test
    void closeSessionDeletesImmediatelyWithClientCloseTombstone() {
        RecordingListener listener = new RecordingListener();
        engine.addServiceChangeListener(listener);
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);
        assertThat(engine.apRev(service)).isEqualTo(1L);

        int deleted = engine.closeSession(session.sessionId());

        assertThat(deleted).isEqualTo(1);
        assertThat(engine.session(session.sessionId())).isNull();
        InstanceRecord tombstone = engine.record(key);
        assertThat(tombstone.deleted()).isTrue();
        assertThat(tombstone.deleteReason()).isEqualTo(DeleteReason.CLIENT_CLOSE);
        // Close 直接推进 apRev 并通知，无需等宽限期到期。
        assertThat(engine.apRev(service)).isEqualTo(2L);
        assertThat(listener.apRevs).containsExactly(1L, 2L);

        // 重复 Close 幂等：会话已移除，返回 0 且不再推进 apRev。
        assertThat(engine.closeSession(session.sessionId())).isZero();
        assertThat(engine.apRev(service)).isEqualTo(2L);
    }

    /** 验证：普通断流只进入 DISCONNECTED 宽限期，不立即删除实例；宽限期到期后才按 SESSION_GRACE_EXPIRED 删除。 */
    @Test
    void disconnectOnlyStartsGracePeriodUnlikeClose() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);

        engine.disconnectSession(session.sessionId());

        assertThat(engine.session(session.sessionId()).state()).isEqualTo(SessionState.DISCONNECTED);
        assertThat(engine.record(key).deleted()).isFalse();
        assertThat(engine.expireDisconnectGrace()).isZero();

        clock.advance(RegistryConfig.DEFAULT_DISCONNECT_GRACE_MS);
        assertThat(engine.expireDisconnectGrace()).isEqualTo(1);
        assertThat(engine.record(key).deleted()).isTrue();
        assertThat(engine.record(key).deleteReason()).isEqualTo(DeleteReason.SESSION_GRACE_EXPIRED);
    }
}
