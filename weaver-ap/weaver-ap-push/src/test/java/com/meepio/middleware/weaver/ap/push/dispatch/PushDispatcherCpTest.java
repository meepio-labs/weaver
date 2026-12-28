package com.meepio.middleware.weaver.ap.push.dispatch;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link PushDispatcher} 与 CP 投影缓存集成单测：验证 CP 变更只对有订阅者的受影响服务标脏，
 * 读到的合并快照使用该服务 cpRev 与 CP 持久实例。
 */
class PushDispatcherCpTest {
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 全局配置（默认合并窗口 200ms）。 */
    private final RegistryConfig config = RegistryConfig.defaults();
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, config, clock, null);
    /** 订阅注册表。 */
    private final SubscriptionRegistry subscriptions = new SubscriptionRegistry();
    /** CP 投影缓存。 */
    private final CpProjectionCache cpCache = new CpProjectionCache();
    /** 被测分发引擎（启用 CP 合并视图）。 */
    private final PushDispatcher dispatcher = new PushDispatcher(engine, subscriptions, clock, config, cpCache);
    /** 已订阅的 AP 服务键。 */
    private final ServiceKey subscribedService = InstanceFixtures.service("orders");
    /** 未订阅的 AP 服务键。 */
    private final ServiceKey unsubscribedService = InstanceFixtures.service("billing");

    /** 收集快照的测试订阅者。 */
    private static final class CollectingSubscriber implements PushSubscriber {
        /** 订阅者 ID。 */
        private final String id;
        /** 关注的服务。 */
        private final ServiceKey serviceKey;
        /** 收到的快照列表。 */
        final List<ClientServiceSnapshot> received = new ArrayList<ClientServiceSnapshot>();

        /** 构造测试订阅者。 */
        CollectingSubscriber(String id, ServiceKey serviceKey) {
            this.id = id;
            this.serviceKey = serviceKey;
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
            received.add(snapshot);
        }
    }

    /** 构造只含单个 CP 持久实例的状态快照。 */
    private static CpStateSnapshot snapshotWith(CpServiceKey serviceKey, String host) {
        CpInstanceKey instanceKey = CpInstanceKey.of(serviceKey, host, 8080);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-" + host, true, 100,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "default");
        TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        instances.put(instanceKey, PersistentInstance.of(instanceKey, spec, "rv-1", 1L));
        return new CpStateSnapshot(instances, new TreeMap<CpServiceKey, ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<IdempotencyKey, IdempotencyRecord>(),
                0L, 0L, 0L);
    }

    /** CP 写只对“有订阅者的受影响服务”标脏；推送快照采用该服务 cpRev 并合并 CP 持久实例。 */
    @Test
    void cpChangeMarksOnlySubscribedAffectedServiceDirty() {
        dispatcher.start();
        try {
            CollectingSubscriber subscriber = new CollectingSubscriber("sub-1", subscribedService);
            subscriptions.add(subscriber);
            CpServiceKey cpSubscribed = CpServiceKey.of("default", "default", "orders");
            CpServiceKey cpUnsubscribed = CpServiceKey.of("default", "default", "billing");

            // 1. 无关服务 CP 写：无人订阅，不标脏。
            cpCache.apply(1L, Collections.singleton(cpUnsubscribed), snapshotWith(cpUnsubscribed, "10.0.0.2"));
            assertThat(dispatcher.pendingServices()).isZero();

            // 2. 已订阅服务的 CP 写：只标脏该服务，等待合并窗口到期后推送合并快照。
            cpCache.apply(2L, Collections.singleton(cpSubscribed), snapshotWith(cpSubscribed, "10.0.0.1"));
            assertThat(dispatcher.pendingServices()).isEqualTo(1);
            assertThat(dispatcher.flushDue()).isZero();
            clock.advance(config.pushCoalesceWindowMs());
            assertThat(dispatcher.flushDue()).isEqualTo(1);

            assertThat(subscriber.received).hasSize(1);
            ClientServiceSnapshot snapshot = subscriber.received.get(0);
            assertThat(snapshot.cpRev()).isEqualTo(2L);
            assertThat(snapshot.apRev()).isZero();
            assertThat(snapshot.instances()).hasSize(1);
            assertThat(snapshot.instances().get(0).durability()).isEqualTo(Durability.PERSISTENT);
            assertThat(snapshot.instances().get(0).ephemeralAlive()).isFalse();
            assertThat(snapshot.instances().get(0).key().host()).isEqualTo("10.0.0.1");
        } finally {
            dispatcher.stop();
        }
    }

    /** stop() 后 CP 变更不再标脏（监听器解绑）。 */
    @Test
    void stopDetachesCpViewListener() {
        dispatcher.start();
        subscriptions.add(new CollectingSubscriber("sub-1", subscribedService));
        dispatcher.stop();

        CpServiceKey cpSubscribed = CpServiceKey.of("default", "default", "orders");
        cpCache.apply(1L, Collections.singleton(cpSubscribed), snapshotWith(cpSubscribed, "10.0.0.1"));

        assertThat(dispatcher.pendingServices()).isZero();
    }
}
