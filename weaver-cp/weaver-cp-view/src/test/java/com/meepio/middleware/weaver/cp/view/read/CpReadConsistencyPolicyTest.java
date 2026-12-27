package com.meepio.middleware.weaver.cp.view.read;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CP 读一致性策略单测：默认 ReadIndex；LeaseRead 仅开关开启且租约有效时生效，否则自动降级；
 * LocalCacheRead 始终按请求生效。
 */
class CpReadConsistencyPolicyTest {
    /** 未指定等级（null）默认解析为 ReadIndex。 */
    @Test
    void nullRequestDefaultsToReadIndex() {
        assertThat(CpReadConsistencyPolicy.requestedOrDefault(null)).isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(CpReadConsistencyPolicy.effective(null, true, true)).isEqualTo(ConsistencyLevel.READ_INDEX);
    }

    /** LeaseRead：仅开关开启且租约有效时生效，否则降级为 ReadIndex。 */
    @Test
    void leaseReadFallsBackToReadIndexWhenDisabledOrLeaseInvalid() {
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.LEASE_READ, true, true))
                .isEqualTo(ConsistencyLevel.LEASE_READ);
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.LEASE_READ, false, true))
                .isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.LEASE_READ, true, false))
                .isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.LEASE_READ, false, false))
                .isEqualTo(ConsistencyLevel.READ_INDEX);
    }

    /** LocalCacheRead 为显式 opt-in 选项，不受租约开关影响。 */
    @Test
    void localCacheReadStaysLocalCacheRead() {
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.LOCAL_CACHE_READ, false, false))
                .isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);
        assertThat(CpReadConsistencyPolicy.effective(ConsistencyLevel.READ_INDEX, true, true))
                .isEqualTo(ConsistencyLevel.READ_INDEX);
    }
}
