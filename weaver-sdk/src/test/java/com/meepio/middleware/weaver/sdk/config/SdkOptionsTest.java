package com.meepio.middleware.weaver.sdk.config;

import com.meepio.middleware.weaver.proto.Capability;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SdkOptions} 单元测试：覆盖默认值、快捷工厂、参数校验与不可变性。
 */
class SdkOptionsTest {
    /** 默认选项应包含协议版本、心跳能力与退避默认值。 */
    @Test
    void fillsDefaultsAndTrimsEndpoints() {
        SdkOptions options = SdkOptions.builder()
                .addEndpoint(" 127.0.0.1:9090 ")
                .build();

        assertThat(options.endpoints()).containsExactly("127.0.0.1:9090");
        assertThat(options.clientId()).isEqualTo(SdkOptions.DEFAULT_CLIENT_ID);
        assertThat(options.protocolVersion()).isEqualTo(SdkOptions.DEFAULT_PROTOCOL_VERSION);
        assertThat(options.capabilities()).containsExactly(Capability.BATCH_HEARTBEAT);
        assertThat(options.reconnectInitialDelayMs()).isEqualTo(SdkOptions.DEFAULT_RECONNECT_INITIAL_DELAY_MS);
        assertThat(options.reconnectMaxDelayMs()).isEqualTo(SdkOptions.DEFAULT_RECONNECT_MAX_DELAY_MS);
        assertThat(options.rpcTimeoutMs()).isEqualTo(SdkOptions.DEFAULT_RPC_TIMEOUT_MS);
        assertThat(options.retryInitialDelayMs()).isEqualTo(SdkOptions.DEFAULT_RETRY_INITIAL_DELAY_MS);
        assertThat(options.retryMaxDelayMs()).isEqualTo(SdkOptions.DEFAULT_RETRY_MAX_DELAY_MS);
        assertThat(options.maxSnapshotChunks()).isEqualTo(SdkOptions.DEFAULT_MAX_SNAPSHOT_CHUNKS);
        // 磁盘缓存默认关闭：未配置目录，stale 冷启动兜底必须显式开启。
        assertThat(options.localSnapshotDir()).isNull();
        assertThat(options.maxCacheBytes()).isEqualTo(SdkOptions.DEFAULT_MAX_CACHE_BYTES);
        assertThat(options.maxServices()).isEqualTo(SdkOptions.DEFAULT_MAX_SERVICES);
        assertThat(options.cacheTtlMs()).isEqualTo(SdkOptions.DEFAULT_CACHE_TTL_MS);
        assertThat(options.allowStaleOnStartup()).isFalse();
    }

    /** 快捷工厂等价于单 endpoint 的 builder 构建。 */
    @Test
    void forEndpointBuildsSingleEndpointOptions() {
        SdkOptions options = SdkOptions.forEndpoint("localhost:9090");

        assertThat(options.endpoints()).containsExactly("localhost:9090");
        assertThat(options.clientId()).isEqualTo(SdkOptions.DEFAULT_CLIENT_ID);
    }

    /** endpoints 与 capabilities 对外只读，业务无法修改内部集合。 */
    @Test
    void exposesImmutableCollections() {
        SdkOptions options = SdkOptions.builder()
                .endpoints(Arrays.asList("a:1", "b:2"))
                .capabilities(Collections.singletonList(Capability.PUSH_DELTA))
                .build();

        assertThat(options.endpoints()).containsExactly("a:1", "b:2");
        assertThat(options.capabilities()).containsExactly(Capability.PUSH_DELTA);
        assertThatThrownBy(() -> options.endpoints().add("c:3"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> options.capabilities().add(Capability.BATCH_HEARTBEAT))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    /** 合法自定义参数必须被完整保留。 */
    @Test
    void preservesCustomValues() {
        SdkOptions options = SdkOptions.builder()
                .addEndpoint("a:1")
                .clientId("order-service")
                .protocolVersion(2)
                .capabilities(Collections.<Capability>emptyList())
                .reconnectInitialDelayMs(10L)
                .reconnectMaxDelayMs(100L)
                .rpcTimeoutMs(2_000L)
                .retryInitialDelayMs(5L)
                .retryMaxDelayMs(50L)
                .maxSnapshotChunks(16)
                .localSnapshotDir(" /tmp/weaver-sdk-cache ")
                .maxCacheBytes(1_024L)
                .maxServices(8)
                .cacheTtlMs(10_000L)
                .allowStaleOnStartup(true)
                .build();

        assertThat(options.clientId()).isEqualTo("order-service");
        assertThat(options.protocolVersion()).isEqualTo(2);
        assertThat(options.capabilities()).isEmpty();
        assertThat(options.reconnectInitialDelayMs()).isEqualTo(10L);
        assertThat(options.reconnectMaxDelayMs()).isEqualTo(100L);
        assertThat(options.rpcTimeoutMs()).isEqualTo(2_000L);
        assertThat(options.retryInitialDelayMs()).isEqualTo(5L);
        assertThat(options.retryMaxDelayMs()).isEqualTo(50L);
        assertThat(options.maxSnapshotChunks()).isEqualTo(16);
        assertThat(options.localSnapshotDir()).isEqualTo("/tmp/weaver-sdk-cache");
        assertThat(options.maxCacheBytes()).isEqualTo(1_024L);
        assertThat(options.maxServices()).isEqualTo(8);
        assertThat(options.cacheTtlMs()).isEqualTo(10_000L);
        assertThat(options.allowStaleOnStartup()).isTrue();
    }

    /** allowStaleOnStartup=true 必须同时配置本地缓存目录；缓存参数必须为正数。 */
    @Test
    void validatesDiskCacheOptions() {
        assertThatThrownBy(() -> SdkOptions.builder()
                .addEndpoint("a:1")
                .allowStaleOnStartup(true)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("localSnapshotDir");
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").localSnapshotDir("  "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").maxCacheBytes(0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").maxServices(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").cacheTtlMs(-1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** 缺少 endpoint、非法 endpoint 与非法数值应在构造阶段快速失败。 */
    @Test
    void rejectsInvalidConfiguration() {
        assertThatThrownBy(() -> SdkOptions.builder().build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("endpoint");
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("  "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().endpoints(Collections.<String>emptyList()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").clientId(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").protocolVersion(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").rpcTimeoutMs(-1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkOptions.builder().addEndpoint("a:1").maxSnapshotChunks(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** 退避上限小于初始值必须在 build 阶段被拒绝。 */
    @Test
    void rejectsReversedBackoffBounds() {
        assertThatThrownBy(() -> SdkOptions.builder()
                .addEndpoint("a:1")
                .reconnectInitialDelayMs(500L)
                .reconnectMaxDelayMs(100L)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reconnectMaxDelayMs");
        assertThatThrownBy(() -> SdkOptions.builder()
                .addEndpoint("a:1")
                .retryInitialDelayMs(500L)
                .retryMaxDelayMs(100L)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryMaxDelayMs");
    }
}
