package com.meepio.middleware.weaver.ap.push.dispatch;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 推送分发引擎单测：验证合并窗口内多次变更只分发一次、窗口未到期不推送、
 * 订阅者异常隔离与无订阅者跳过装配。
 */
class PushDispatcherTest {
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置（默认合并窗口 200ms）。 */
    private final RegistryConfig config = RegistryConfig.defaults();
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, config, clock, null);
    /** 订阅注册表。 */
    private final SubscriptionRegistry subscriptions = new SubscriptionRegistry();
    /** 被测分发引擎。 */
    private final PushDispatcher dispatcher = new PushDispatcher(engine, subscriptions, clock, config);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");

    /** 收集快照的测试订阅者。 */
    private static final class CollectingSubscriber implements PushSubscriber {
        /** 订阅者 ID。 */
        private final String id;
        /** 关注的服务。 */
        private final ServiceKey serviceKey;
        /** 收到的快照列表。 */
        final List<ClientServiceSnapshot> received = new ArrayList<ClientServiceSnapshot>();
        /** 是否在 offer 时抛出异常。 */
        private final boolean failing;

        /** 构造测试订阅者。 */
        CollectingSubscriber(String id, ServiceKey serviceKey, boolean failing) {
            this.id = id;
            this.serviceKey = serviceKey;
            this.failing = failing;
        }

        @Override
        public String subscriberId() {
            return id;
        }

        @Override
        public ServiceKey serviceKey() {
            return serviceKey;
        }

        @Override
        public void offer(ClientServiceSnapshot snapshot) {
            if (failing) {
                throw new IllegalStateException("simulated slow subscriber failure");
            }
            received.add(snapshot);
        }
    }

    /** 验证：合并窗口内连续多次同一服务变更只产出一份最新完整快照，窗口到期前不分发。 */
    @Test
    void coalescesMultipleChangesIntoOneSnapshotPerWindow() {
        engine.addServiceChangeListener(dispatcher);
        CollectingSubscriber subscriber = new CollectingSubscriber("sub-1", service, false);
        subscriptions.add(subscriber);
        SessionInfo session = engine.openSession();
        InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.1", 8080);

        // 窗口内连续注册两个实例：两次 apRev 推进应合并为一条待推送记录。
        engine.register(session.sessionId(), registration);
        engine.register(session.sessionId(),
                InstanceFixtures.registration(service, "10.0.0.2", 8080));
        assertThat(dispatcher.pendingServices()).isEqualTo(1);

        // 窗口未到期：不产生推送。
        assertThat(dispatcher.flushDue()).isZero();
        assertThat(subscriber.received).isEmpty();

        // 窗口到期：只分发一次，快照包含两个实例且 apRev 为最新值。
        clock.advance(config.pushCoalesceWindowMs());
        assertThat(dispatcher.flushDue()).isEqualTo(1);
        assertThat(subscriber.received).hasSize(1);
        ClientServiceSnapshot snapshot = subscriber.received.get(0);
        assertThat(snapshot.serviceKey()).isEqualTo(service);
        assertThat(snapshot.apRev()).isEqualTo(2L);
        assertThat(snapshot.instances()).hasSize(2);
        assertThat(dispatcher.pendingServices()).isZero();
    }

    /** 验证：单个订阅者抛异常不影响同服务其他订阅者收到快照，分发计数只统计成功 offer。 */
    @Test
    void subscriberFailureDoesNotBlockOtherSubscribers() {
        CollectingSubscriber failing = new CollectingSubscriber("sub-fail", service, true);
        CollectingSubscriber healthy = new CollectingSubscriber("sub-ok", service, false);
        subscriptions.add(failing);
        subscriptions.add(healthy);
        dispatcher.markDirty(service, 1L, 0L);
        clock.advance(config.pushCoalesceWindowMs());

        int delivered = dispatcher.flushDue();

        assertThat(delivered).isEqualTo(1);
        assertThat(healthy.received).hasSize(1);
        assertThat(healthy.received.get(0).serviceKey()).isEqualTo(service);
    }

    /** 验证：无订阅者时跳过快照装配，不产生无效推送。 */
    @Test
    void skipsAssemblyWhenNoSubscribers() {
        dispatcher.markDirty(service, 1L, 0L);
        clock.advance(config.pushCoalesceWindowMs());

        assertThat(dispatcher.flushDue()).isZero();
        assertThat(dispatcher.pendingServices()).isZero();
    }
}
