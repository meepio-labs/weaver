package com.meepio.middleware.weaver.ap.model.health;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link HealthConvergence} 单测：验证健康 overlay 收敛规则——空集合默认态、
 * HLC 最新优先、同 HLC 按探测节点 ID 字典序 tie-break、实例过滤。
 */
class HealthConvergenceTest {
    /** 测试实例键。 */
    private static final InstanceKey KEY = InstanceKey.of(ServiceKey.of("ns", "default", "svc"), "10.0.0.1", 8080);

    /** 无任何健康记录时回退到调用方给定默认状态。 */
    @Test
    void emptyOverlayResolvesToDefaultStatus() {
        assertThat(HealthConvergence.resolve(Collections.<HealthRecord>emptyList(), HealthStatus.HEALTHY))
                .isEqualTo(HealthStatus.HEALTHY);
    }

    /** 不同探测节点间 HLC 更新（物理时间更晚）的记录胜出。 */
    @Test
    void latestHlcWinsAcrossProbeSources() {
        HealthRecord older = HealthRecord.of(KEY, "node-a", HealthStatus.UNHEALTHY,
                Hlc.of(1000L, 0L, "node-a"), 1L, 1L);
        HealthRecord newer = HealthRecord.of(KEY, "node-b", HealthStatus.HEALTHY,
                Hlc.of(2000L, 0L, "node-b"), 1L, 2L);

        assertThat(HealthConvergence.winner(older, newer)).isEqualTo(newer);
        assertThat(HealthConvergence.resolve(Arrays.asList(older, newer), HealthStatus.HEALTHY))
                .isEqualTo(HealthStatus.HEALTHY);
    }

    /** HLC 完全相同时，healthSourceNodeId 字典序更大的记录胜出，保证各节点裁决一致。 */
    @Test
    void equalHlcBreaksTieByLexicographicallyLargerSourceNodeId() {
        Hlc same = Hlc.of(1000L, 3L, "shared");
        HealthRecord fromA = HealthRecord.of(KEY, "node-a", HealthStatus.HEALTHY, same, 1L, 1L);
        HealthRecord fromB = HealthRecord.of(KEY, "node-b", HealthStatus.UNHEALTHY, same, 1L, 2L);

        assertThat(HealthConvergence.winner(fromA, fromB)).isEqualTo(fromB);
        assertThat(HealthConvergence.resolve(Arrays.asList(fromB, fromA), HealthStatus.HEALTHY))
                .isEqualTo(HealthStatus.UNHEALTHY);
    }

    /** 按实例键过滤时只保留目标实例的记录，其他实例记录被排除。 */
    @Test
    void collectForInstanceFiltersOtherKeys() {
        InstanceKey other = InstanceKey.of(ServiceKey.of("ns", "default", "svc"), "10.0.0.2", 8080);
        HealthRecord mine = HealthRecord.of(KEY, "node-a", HealthStatus.HEALTHY,
                Hlc.of(1000L, 0L, "node-a"), 1L, 1L);
        HealthRecord theirs = HealthRecord.of(other, "node-a", HealthStatus.UNHEALTHY,
                Hlc.of(1000L, 0L, "node-a"), 1L, 2L);

        List<HealthRecord> result = HealthConvergence.collectForInstance(Arrays.asList(mine, theirs), KEY);
        assertThat(result).containsExactly(mine);
    }
}
