package com.meepio.middleware.weaver.server.metrics;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.wiring.AdminMetricsAdapter;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link NodeMetricsCollector} 单测：验证单节点模式下 AP/推送/SWIM/同步 Gauge 采样与
 * {@link AdminMetricsAdapter} 的 Gauge/Counter 合并输出。
 */
class NodeMetricsCollectorTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.of("ns", "default", "orders");

    /** 单节点模式下采样服务/会话/订阅/待推送计数，并把本节点记为唯一 ALIVE 成员。 */
    @Test
    void samplesSingleNodeGaugesAndAdminMetricsExposesGaugeType() {
        ManualClock clock = new ManualClock(1_000_000L);
        MetricsRegistry metrics = new MetricsRegistry();
        RegistryConfig config = RegistryConfig.builder().pushCoalesceWindowMs(200L).build();
        ApEngine engine = new ApEngine("node-a", 7L, config, clock, null, metrics);
        engine.openSession();
        String sessionId = engine.openSession().sessionId();
        engine.register(sessionId, InstanceRegistration.of(SERVICE, "10.0.0.1", 8080,
                Collections.<String, String>emptyMap(), "http", "za", "ra", "1.0.0", "default"));

        SubscriptionRegistry registry = new SubscriptionRegistry();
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
                // 指标采样不涉及投递内容。
            }
        });
        PushDispatcher dispatcher = new PushDispatcher(engine, registry, clock, config, metrics);
        dispatcher.markDirty(SERVICE, 1L, 0L);

        NodeMetricsCollector collector = new NodeMetricsCollector(engine, registry, dispatcher, null, metrics);
        collector.refresh();

        assertThat(metrics.gaugeValue(MetricNames.AP_SERVICES)).isEqualTo(1L);
        assertThat(metrics.gaugeValue(MetricNames.AP_SESSIONS)).isEqualTo(2L);
        assertThat(metrics.gaugeValue(MetricNames.PUSH_SUBSCRIPTIONS)).isEqualTo(1L);
        assertThat(metrics.gaugeValue(MetricNames.PUSH_SUBSCRIBED_SERVICES)).isEqualTo(1L);
        assertThat(metrics.gaugeValue(MetricNames.PUSH_PENDING_SERVICES)).isEqualTo(1L);
        assertThat(metrics.gaugeValue(MetricNames.SWIM_ALIVE_MEMBERS)).isEqualTo(1L);
        assertThat(metrics.gaugeValue(MetricNames.SWIM_SUSPECT_MEMBERS)).isEqualTo(0L);
        assertThat(metrics.gaugeValue(MetricNames.SWIM_DEAD_MEMBERS)).isEqualTo(0L);
        assertThat(metrics.gaugeValue(MetricNames.SYNC_FLOWS)).isEqualTo(0L);
        assertThat(metrics.gaugeValue(MetricNames.AP_GAP_BUFFER_DEPTH)).isEqualTo(0L);
        assertThat(metrics.gaugeValue(MetricNames.PEER_PENDING_RESYNC)).isEqualTo(0L);

        // 管理指标适配器：Counter 与 Gauge 合并排序输出，Gauge 类型为 gauge。
        metrics.increment(MetricNames.AP_REMOTE_APPLY_TOTAL);
        AdminMetricsAdapter adapter = new AdminMetricsAdapter(metrics, collector);
        List<MetricView> snapshot = adapter.snapshot();
        assertThat(snapshot).extracting(MetricView::name).contains("ap_remote_apply_total", "ap_services");
        MetricView applyMetric = find(snapshot, "ap_remote_apply_total");
        MetricView servicesMetric = find(snapshot, "ap_services");
        assertThat(applyMetric.type()).isEqualTo(MetricView.TYPE_COUNTER);
        assertThat(servicesMetric.type()).isEqualTo(MetricView.TYPE_GAUGE);
        assertThat(servicesMetric.value()).isEqualTo(1L);
    }

    /** 按名称查找指标。 */
    private static MetricView find(List<MetricView> metrics, String name) {
        for (MetricView metric : metrics) {
            if (name.equals(metric.name())) {
                return metric;
            }
        }
        throw new AssertionError("metric not found: " + name);
    }
}
