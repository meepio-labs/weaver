package com.meepio.middleware.weaver.ap.push.dispatch;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 推送分发指标单测：验证快照投递次数与合并窗口投递延迟累计。
 */
class PushDispatcherMetricsTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.of("ns", "default", "orders");

    /** 合并窗口到期后成功投递的快照计入 push_snapshot_total，并按首次标记时间累计延迟。 */
    @Test
    void recordsSnapshotDeliveriesAndCoalescedDeliveryLatency() {
        ManualClock clock = new ManualClock(10_000L);
        RegistryConfig config = RegistryConfig.builder().pushCoalesceWindowMs(200L).build();
        MetricsRegistry metrics = new MetricsRegistry();
        ApEngine engine = new ApEngine("node-a", 1L, config, clock, null);
        SubscriptionRegistry registry = new SubscriptionRegistry();
        final int[] delivered = {0};
        registry.add(new PushSubscriber() {
            @Override
            public String subscriberId() {
                return "sub-1";
            }

            @Override
            public ServiceKey serviceKey() {
                return SERVICE;
            }

            @Override
            public void offer(ClientServiceSnapshot snapshot) {
                delivered[0]++;
            }
        });
        PushDispatcher dispatcher = new PushDispatcher(engine, registry, clock, config, metrics);
        dispatcher.markDirty(SERVICE, 3L, 0L);

        // 10_000 标记，窗口 200ms → 到期 10_200；未到期不分发。
        clock.set(10_199L);
        assertThat(dispatcher.flushDue()).isZero();
        clock.set(10_250L);
        assertThat(dispatcher.flushDue()).isEqualTo(1);
        assertThat(delivered[0]).isEqualTo(1);
        assertThat(metrics.value(MetricNames.PUSH_SNAPSHOT_TOTAL)).isEqualTo(1L);
        // 延迟 = 10_250 - 10_000 = 250ms。
        assertThat(metrics.value(MetricNames.PUSH_DELIVERY_LATENCY)).isEqualTo(250L);

        // 无订阅者时不计投递；再次投递累计。
        dispatcher.markDirty(SERVICE, 4L, 0L);
        clock.set(10_700L);
        assertThat(dispatcher.flushDue()).isEqualTo(1);
        assertThat(metrics.value(MetricNames.PUSH_SNAPSHOT_TOTAL)).isEqualTo(2L);
        assertThat(metrics.value(MetricNames.PUSH_DELIVERY_LATENCY)).isEqualTo(700L);
    }
}
