package com.meepio.middleware.weaver.observability.metric;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link MetricsRegistry} Gauge 能力单测：设置/增减/快照/未注册读取不创建。
 */
class MetricsRegistryTest {

    /** Gauge 支持 set/add/读取，快照包含当前值且读取未注册名称不创建指标。 */
    @Test
    void gaugeSupportsSetAddAndSnapshotWithoutCreatingOnRead() {
        MetricsRegistry registry = new MetricsRegistry();
        assertThat(registry.gaugeValue("ap_services")).isEqualTo(0L);
        assertThat(registry.gaugeSnapshot()).isEmpty();

        Gauge gauge = registry.gauge("ap_services");
        gauge.set(3L);
        assertThat(gauge.get()).isEqualTo(3L);
        gauge.add(-1L);
        assertThat(registry.gaugeValue("ap_services")).isEqualTo(2L);
        assertThat(registry.gaugeSnapshot()).containsOnlyKeys("ap_services");
        assertThat(registry.gauge("ap_services")).isSameAs(gauge);

        // 读取不存在的 Gauge 不创建条目。
        assertThat(registry.gaugeValue("not_registered")).isEqualTo(0L);
        assertThat(registry.gaugeSnapshot()).containsOnlyKeys("ap_services");
        // counter 与 gauge 命名空间相互独立。
        registry.increment("ap_services");
        assertThat(registry.value("ap_services")).isEqualTo(1L);
        assertThat(registry.gaugeValue("ap_services")).isEqualTo(2L);
    }
}
