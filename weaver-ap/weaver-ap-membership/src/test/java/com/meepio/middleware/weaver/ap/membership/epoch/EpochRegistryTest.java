package com.meepio.middleware.weaver.ap.membership.epoch;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link EpochRegistry} 单测：覆盖 epoch 单调接受、回退拒绝（EPOCH_ROLLBACK）与按节点独立记录。
 */
class EpochRegistryTest {
    /** 验证同一节点 epoch 递增可接受、重复幂等，回退到更小值被拒绝且水位不被降低。 */
    @Test
    void acceptsMonotonicEpochsAndRejectsRollback() {
        EpochRegistry registry = new EpochRegistry();
        assertThat(registry.announce("node-a", 100L).accepted()).isTrue();
        assertThat(registry.recordedEpoch("node-a")).isEqualTo(100L);
        assertThat(registry.announce("node-a", 100L).accepted()).isTrue();
        assertThat(registry.announce("node-a", 200L).accepted()).isTrue();
        assertThat(registry.recordedEpoch("node-a")).isEqualTo(200L);

        EpochRegistry.AnnounceDecision rollback = registry.announce("node-a", 150L);
        assertThat(rollback.accepted()).isFalse();
        assertThat(rollback.code()).isEqualTo(ErrorCode.EPOCH_ROLLBACK);
        assertThat(rollback.recordedEpoch()).isEqualTo(200L);
        assertThat(registry.recordedEpoch("node-a")).isEqualTo(200L);
    }

    /** 验证不同节点的不冲突 epoch 各自维护，不会互相覆盖。 */
    @Test
    void tracksMaxEpochIndependentlyPerNode() {
        EpochRegistry registry = new EpochRegistry();
        assertThat(registry.announce("node-a", 100L).accepted()).isTrue();
        assertThat(registry.announce("node-b", 50L).accepted()).isTrue();
        assertThat(registry.recordedEpoch("node-a")).isEqualTo(100L);
        assertThat(registry.recordedEpoch("node-b")).isEqualTo(50L);
    }
}
