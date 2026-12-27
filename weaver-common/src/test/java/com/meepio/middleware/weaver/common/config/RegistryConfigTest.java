package com.meepio.middleware.weaver.common.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link RegistryConfig} 单测：校验默认参数与设计冻结基线一致，并拒绝非法时间组合。
 */
class RegistryConfigTest {
    /** 默认值必须与设计文档 §18 冻结参数一致（心跳 5s、TTL 15s、宽限 3s、Gap 缓冲 1000、DELTA 默认关闭）。 */
    @Test
    void defaultsFollowFrozenBaseline() {
        RegistryConfig config = RegistryConfig.defaults();
        assertThat(config.heartbeatIntervalMs()).isEqualTo(5_000L);
        assertThat(config.sessionTtlMs()).isEqualTo(15_000L);
        assertThat(config.disconnectGraceMs()).isEqualTo(3_000L);
        assertThat(config.graceSweepIntervalMs()).isEqualTo(1_000L);
        assertThat(config.gapBufferMaxEvents()).isEqualTo(1_000);
        assertThat(config.disableDeltaPush()).isTrue();
        assertThat(config.protocolVersion()).isEqualTo(1);
        // 推送刷新周期、注册批次上限、会话实例上限、快照分片大小必须与默认冻结值一致。
        assertThat(config.pushFlushIntervalMs()).isEqualTo(50L);
        assertThat(config.maxRegisterBatch()).isEqualTo(1_000);
        assertThat(config.maxInstancesPerSession()).isEqualTo(10_000);
        assertThat(config.snapshotChunkBytes()).isEqualTo(256 * 1024);
    }

    /** sessionTtl 必须大于 disconnectGrace，否则宽限期失去意义，构造时直接拒绝。 */
    @Test
    void rejectsTtlSmallerThanGrace() {
        assertThatThrownBy(() -> RegistryConfig.builder()
                .sessionTtlMs(1_000L)
                .disconnectGraceMs(3_000L)
                .build()).isInstanceOf(IllegalArgumentException.class);
    }

    /** 主动探测默认关闭，默认参数符合 M3 基线建议值。 */
    @Test
    void probeDefaultsAreSafeAndDisabled() {
        RegistryConfig config = RegistryConfig.defaults();
        assertThat(config.probeEnabled()).isFalse();
        assertThat(config.probeIntervalMs()).isEqualTo(5_000L);
        assertThat(config.probeTimeoutMs()).isEqualTo(1_000L);
        assertThat(config.probeFailureThreshold()).isEqualTo(3);
        assertThat(config.probeSuccessThreshold()).isEqualTo(2);
        assertThat(config.probeConcurrency()).isEqualTo(8);
        assertThat(config.probeScanIntervalMs()).isEqualTo(1_000L);
        assertThat(config.probeBackoffMaxMs()).isEqualTo(30_000L);
        assertThat(config.probeJitterPercent()).isEqualTo(10);
    }

    /** 探测参数非法组合必须拒绝：退避上限小于基础间隔、抖动越界、阈值/并发非正。 */
    @Test
    void rejectsInvalidProbeConfiguration() {
        assertThatThrownBy(() -> RegistryConfig.builder()
                .probeIntervalMs(5_000L)
                .probeBackoffMaxMs(1_000L)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeBackoffMaxMs");
        assertThatThrownBy(() -> RegistryConfig.builder().probeJitterPercent(101).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeJitterPercent");
        assertThatThrownBy(() -> RegistryConfig.builder().probeJitterPercent(-1).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeJitterPercent");
        assertThatThrownBy(() -> RegistryConfig.builder().probeFailureThreshold(0).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeFailureThreshold");
        assertThatThrownBy(() -> RegistryConfig.builder().probeSuccessThreshold(0).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeSuccessThreshold");
        assertThatThrownBy(() -> RegistryConfig.builder().probeConcurrency(0).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeConcurrency");
        assertThatThrownBy(() -> RegistryConfig.builder().probeTimeoutMs(0L).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("probeTimeoutMs");
    }

    /** toBuilder 复制全部字段，可在此基础上覆盖单个参数而不丢失其余自定义值。 */
    @Test
    void toBuilderCopiesAllFieldsAndAllowsOverrides() {
        RegistryConfig original = RegistryConfig.builder()
                .heartbeatIntervalMs(6_000L)
                .sessionTtlMs(20_000L)
                .disconnectGraceMs(4_000L)
                .swimFanout(5)
                .cpLeaseReadEnabled(true)
                .probeEnabled(true)
                .probeIntervalMs(2_000L)
                .probeJitterPercent(0)
                .build();
        RegistryConfig copy = original.toBuilder().build();
        assertThat(copy.heartbeatIntervalMs()).isEqualTo(6_000L);
        assertThat(copy.sessionTtlMs()).isEqualTo(20_000L);
        assertThat(copy.disconnectGraceMs()).isEqualTo(4_000L);
        assertThat(copy.swimFanout()).isEqualTo(5);
        assertThat(copy.cpLeaseReadEnabled()).isTrue();
        assertThat(copy.probeEnabled()).isTrue();
        assertThat(copy.probeIntervalMs()).isEqualTo(2_000L);
        assertThat(copy.probeJitterPercent()).isEqualTo(0);

        RegistryConfig overridden = original.toBuilder().probeEnabled(false).build();
        assertThat(overridden.probeEnabled()).isFalse();
        assertThat(overridden.heartbeatIntervalMs()).isEqualTo(6_000L);
    }

    /** 组合配置分段访问器与扁平 getter 必须读取同一份数据，分段校验与旧 Builder 口径一致。 */
    @Test
    void composedSectionsExposeSameValuesAsFlatGetters() {
        RegistryConfig config = RegistryConfig.builder()
                .probeEnabled(true)
                .swimFanout(5)
                .logNodeBudgetBytes(1024L)
                .cpLeaseReadEnabled(true)
                .build();

        assertThat(config.probeConfig().probeEnabled()).isTrue();
        assertThat(config.probeConfig().probeEnabled()).isEqualTo(config.probeEnabled());
        assertThat(config.membershipConfig().swimFanout()).isEqualTo(5);
        assertThat(config.logConfig().logNodeBudgetBytes()).isEqualTo(1024L);
        assertThat(config.cpConfig().cpLeaseReadEnabled()).isTrue();
        assertThat(config.sessionConfig().sessionTtlMs())
                .isEqualTo(RegistryConfig.DEFAULT_SESSION_TTL_MS);
        assertThat(config.syncConfig().gapBufferMaxEvents())
                .isEqualTo(RegistryConfig.DEFAULT_GAP_BUFFER_MAX_EVENTS);
        assertThat(config.pushConfig().disableDeltaPush()).isTrue();
        assertThat(config.protocolConfig().snapshotChunkBytes())
                .isEqualTo(RegistryConfig.DEFAULT_SNAPSHOT_CHUNK_BYTES);
    }
}
