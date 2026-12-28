package com.meepio.middleware.weaver.cp.model.policy;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServiceProbePolicy} 模型校验单测：覆盖合法归一化（类型小写、路径补斜杠）、
 * 默认值工厂以及非法类型/端口/时间/阈值的拒绝。
 */
class ServiceProbePolicyTest {
    /** 测试服务键。 */
    private static final CpServiceKey SERVICE = CpServiceKey.of("prod", "default", "orders");

    /** 合法全字段构造：探测类型小写归一化、路径缺少前导斜杠自动补全。 */
    @Test
    void normalizesProbeTypeAndPath() {
        ServiceProbePolicy policy = ServiceProbePolicy.of(SERVICE, true, " gRPC ", "healthz", 9090,
                " orders.Orders ", 2_000L, 300L, 4, 2, 1234L);

        assertThat(policy.serviceKey()).isEqualTo(SERVICE);
        assertThat(policy.enabled()).isTrue();
        assertThat(policy.probeType()).isEqualTo(ServiceProbePolicy.TYPE_GRPC);
        assertThat(policy.path()).isEqualTo("/healthz");
        assertThat(policy.port()).isEqualTo(9090);
        assertThat(policy.grpcService()).isEqualTo("orders.Orders");
        assertThat(policy.intervalMs()).isEqualTo(2_000L);
        assertThat(policy.timeoutMs()).isEqualTo(300L);
        assertThat(policy.failureThreshold()).isEqualTo(4);
        assertThat(policy.successThreshold()).isEqualTo(2);
        assertThat(policy.updatedAtMs()).isEqualTo(1234L);
    }

    /** 默认值工厂：类型/路径显式、其余字段使用与全局默认一致的权威默认值。 */
    @Test
    void withDefaultsUsesAuthoritativeDefaults() {
        ServiceProbePolicy policy = ServiceProbePolicy.withDefaults(SERVICE, false, "HTTP", "", 99L);

        assertThat(policy.enabled()).isFalse();
        assertThat(policy.probeType()).isEqualTo(ServiceProbePolicy.TYPE_HTTP);
        assertThat(policy.path()).isEqualTo(ServiceProbePolicy.DEFAULT_PATH);
        assertThat(policy.port()).isZero();
        assertThat(policy.grpcService()).isEmpty();
        assertThat(policy.intervalMs()).isEqualTo(ServiceProbePolicy.DEFAULT_INTERVAL_MS);
        assertThat(policy.timeoutMs()).isEqualTo(ServiceProbePolicy.DEFAULT_TIMEOUT_MS);
        assertThat(policy.failureThreshold()).isEqualTo(ServiceProbePolicy.DEFAULT_FAILURE_THRESHOLD);
        assertThat(policy.successThreshold()).isEqualTo(ServiceProbePolicy.DEFAULT_SUCCESS_THRESHOLD);
    }

    /** 非法探测类型、端口、时间与阈值一律拒绝，避免脏配置进入 Raft 日志。 */
    @Test
    void rejectsInvalidFields() {
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "udp", "/", 0, "", 1000L, 100L, 1, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("probeType");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", -1, "", 1000L, 100L, 1, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("port");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", 65536, "", 1000L, 100L, 1, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("port");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", 0, "", 0L, 100L, 1, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("intervalMs");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", 0, "", 1000L, 0L, 1, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("timeoutMs");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", 0, "", 1000L, 100L, 0, 1, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("failureThreshold");
        assertThatThrownBy(() -> ServiceProbePolicy.of(SERVICE, true, "tcp", "/", 0, "", 1000L, 100L, 1, 0, 1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("successThreshold");
        assertThatThrownBy(() -> ServiceProbePolicy.of(null, true, "tcp", "/", 0, "", 1000L, 100L, 1, 1, 1L))
                .isInstanceOf(NullPointerException.class);
    }
}
