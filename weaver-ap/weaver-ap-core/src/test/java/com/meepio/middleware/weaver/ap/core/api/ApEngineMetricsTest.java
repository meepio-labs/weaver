package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AP 核心指标埋点单测：覆盖远端事件应用、收敛延迟、变更日志截断与墓碑水位 GC 指标。
 */
class ApEngineMetricsTest {
    /** 固定时间起点。 */
    private static final long START_MS = 1_000_000L;
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.of("ns", "default", "orders");

    /** 远端事件应用/延迟、日志截断与墓碑 GC 指标均写入共享注册表。 */
    @Test
    void recordsRemoteApplyLatencyLogTrimAndTombstoneGcMetrics() {
        ManualClock clock = new ManualClock(START_MS);
        MetricsRegistry metrics = new MetricsRegistry();
        // 单服务日志条数上限设为 1：连续两次本地注册即可触发截断。
        RegistryConfig config = RegistryConfig.builder().logMaxEntriesPerService(1L).build();
        ApEngine engine = new ApEngine("node-a", 7L, config, clock, null, metrics);

        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), InstanceRegistration.of(SERVICE, "10.0.0.1", 8080,
                Collections.<String, String>emptyMap(), "http", "za", "ra", "1.0.0", "default"));
        assertThat(metrics.value(MetricNames.AP_CHANGE_LOG_TRIM_TOTAL)).isEqualTo(0L);
        engine.register(session.sessionId(), InstanceRegistration.of(SERVICE, "10.0.0.2", 8080,
                Collections.<String, String>emptyMap(), "http", "za", "ra", "1.0.0", "default"));
        assertThat(metrics.value(MetricNames.AP_CHANGE_LOG_TRIM_TOTAL)).isEqualTo(1L);

        // 远端事件 created 于 1200ms 前：应用后累计应用次数与收敛延迟。
        InstanceKey remoteKey = InstanceKey.of(SERVICE, "10.0.0.9", 8080);
        InstanceRegistration remoteRegistration = InstanceRegistration.of(SERVICE, "10.0.0.9", 8080,
                Collections.<String, String>emptyMap(), "http", "za", "ra", "1.0.0", "default");
        InstanceRecord remoteRecord = InstanceRecord.registered(remoteKey, "node-b:3:1", "node-b", 3L, 1L,
                "remote-session", remoteRegistration, EventVersion.of(START_MS - 1_200L, 0L, "node-b", false),
                START_MS - 1_200L);
        ChangeEvent registerEvent = ChangeEvent.forRecord("node-b", 3L, 1L, ChangeType.REGISTER, remoteRecord);
        assertThat(engine.applyRemoteChange(registerEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(metrics.value(MetricNames.AP_REMOTE_APPLY_TOTAL)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.AP_CONVERGENCE_LATENCY)).isEqualTo(1_200L);

        // 远端墓碑 seq=2 应用后，按 prunedThroughSeq=2 做墓碑 GC，累计清理条数。
        InstanceRecord tombstone = remoteRecord.asTombstone(2L,
                EventVersion.of(START_MS, 0L, "node-b", true), DeleteReason.CLIENT_DEREGISTER);
        ChangeEvent tombstoneEvent = ChangeEvent.forRecord("node-b", 3L, 2L, ChangeType.DEREGISTER, tombstone);
        assertThat(engine.applyRemoteChange(tombstoneEvent)).isEqualTo(ApplyResult.APPLIED);
        assertThat(engine.applyPrunedThroughSeq(SERVICE, "node-b", 3L, 2L)).isTrue();
        assertThat(metrics.value(MetricNames.AP_TOMBSTONE_GC_TOTAL)).isEqualTo(1L);
    }
}
