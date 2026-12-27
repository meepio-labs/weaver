package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DiscoveryProperties} 单元测试：覆盖默认值与 {@link SdkOptions} 默认值一致、
 * 配置项到 SDK 选项的完整映射、安全红线校验（allowStale 必须配目录）以及
 * 自动注册配置的 fail-fast 语义。
 */
class DiscoveryPropertiesTest {

    @Test
    void defaultsMatchSdkOptionsDefaults() {
        DiscoveryProperties props = new DiscoveryProperties();

        assertThat(props.isEnabled()).isTrue();
        assertThat(props.isAutoStartup()).isTrue();
        assertThat(props.getEndpoints()).isEmpty();
        assertThat(props.getClientId()).isEqualTo(SdkOptions.DEFAULT_CLIENT_ID);
        assertThat(props.getProtocolVersion()).isEqualTo(SdkOptions.DEFAULT_PROTOCOL_VERSION);
        assertThat(props.getReconnectInitialDelay().toMillis())
                .isEqualTo(SdkOptions.DEFAULT_RECONNECT_INITIAL_DELAY_MS);
        assertThat(props.getReconnectMaxDelay().toMillis())
                .isEqualTo(SdkOptions.DEFAULT_RECONNECT_MAX_DELAY_MS);
        assertThat(props.getRpcTimeout().toMillis()).isEqualTo(SdkOptions.DEFAULT_RPC_TIMEOUT_MS);
        assertThat(props.getRetryInitialDelay().toMillis())
                .isEqualTo(SdkOptions.DEFAULT_RETRY_INITIAL_DELAY_MS);
        assertThat(props.getRetryMaxDelay().toMillis()).isEqualTo(SdkOptions.DEFAULT_RETRY_MAX_DELAY_MS);
        assertThat(props.getMaxSnapshotChunks()).isEqualTo(SdkOptions.DEFAULT_MAX_SNAPSHOT_CHUNKS);
        assertThat(props.getLocalSnapshotDir()).isNull();
        assertThat(props.getMaxCacheBytes()).isEqualTo(SdkOptions.DEFAULT_MAX_CACHE_BYTES);
        assertThat(props.getMaxServices()).isEqualTo(SdkOptions.DEFAULT_MAX_SERVICES);
        assertThat(props.getCacheTtl().toMillis()).isEqualTo(SdkOptions.DEFAULT_CACHE_TTL_MS);
        assertThat(props.isAllowStaleOnStartup()).isFalse();
        assertThat(props.isAutoRegister()).isFalse();
        assertThat(props.getInstances()).isEmpty();
    }

    @Test
    void mapsAllFieldsToSdkOptions() {
        DiscoveryProperties props = new DiscoveryProperties();
        props.setEndpoints(Arrays.asList("host1:9090", "host2:9090"));
        props.setClientId("order-service");
        props.setProtocolVersion(2);
        props.setReconnectInitialDelay(Duration.ofMillis(120L));
        props.setReconnectMaxDelay(Duration.ofSeconds(3L));
        props.setRpcTimeout(Duration.ofSeconds(7L));
        props.setRetryInitialDelay(Duration.ofMillis(80L));
        props.setRetryMaxDelay(Duration.ofSeconds(4L));
        props.setMaxSnapshotChunks(256);
        props.setLocalSnapshotDir(" /tmp/weaver-cache ");
        props.setMaxCacheBytes(1024L * 1024L);
        props.setMaxServices(32);
        props.setCacheTtl(Duration.ofMinutes(30L));
        props.setAllowStaleOnStartup(true);

        SdkOptions options = props.toSdkOptions();

        assertThat(options.endpoints()).containsExactly("host1:9090", "host2:9090");
        assertThat(options.clientId()).isEqualTo("order-service");
        assertThat(options.protocolVersion()).isEqualTo(2);
        assertThat(options.reconnectInitialDelayMs()).isEqualTo(120L);
        assertThat(options.reconnectMaxDelayMs()).isEqualTo(3_000L);
        assertThat(options.rpcTimeoutMs()).isEqualTo(7_000L);
        assertThat(options.retryInitialDelayMs()).isEqualTo(80L);
        assertThat(options.retryMaxDelayMs()).isEqualTo(4_000L);
        assertThat(options.maxSnapshotChunks()).isEqualTo(256);
        assertThat(options.localSnapshotDir()).isEqualTo("/tmp/weaver-cache");
        assertThat(options.maxCacheBytes()).isEqualTo(1024L * 1024L);
        assertThat(options.maxServices()).isEqualTo(32);
        assertThat(options.cacheTtlMs()).isEqualTo(1_800_000L);
        assertThat(options.allowStaleOnStartup()).isTrue();
    }

    @Test
    void rejectsEmptyEndpoints() {
        DiscoveryProperties props = new DiscoveryProperties();

        assertThatThrownBy(props::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.endpoints");
    }

    @Test
    void rejectsBlankEndpointEntry() {
        DiscoveryProperties props = new DiscoveryProperties();
        props.setEndpoints(Arrays.asList("host1:9090", "   "));

        assertThatThrownBy(props::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("blank");
    }

    @Test
    void rejectsBlankClientId() {
        DiscoveryProperties props = validProperties();
        props.setClientId("  ");

        assertThatThrownBy(props::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.client-id");
    }

    @Test
    void rejectsNonPositiveDurationsAndLimits() {
        DiscoveryProperties zeroRpcTimeout = validProperties();
        zeroRpcTimeout.setRpcTimeout(Duration.ZERO);
        assertThatThrownBy(zeroRpcTimeout::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.rpc-timeout");

        DiscoveryProperties nullCacheTtl = validProperties();
        nullCacheTtl.setCacheTtl(null);
        assertThatThrownBy(nullCacheTtl::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.cache-ttl");

        DiscoveryProperties zeroChunks = validProperties();
        zeroChunks.setMaxSnapshotChunks(0);
        assertThatThrownBy(zeroChunks::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.max-snapshot-chunks");

        DiscoveryProperties zeroBytes = validProperties();
        zeroBytes.setMaxCacheBytes(0L);
        assertThatThrownBy(zeroBytes::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.max-cache-bytes");

        DiscoveryProperties zeroServices = validProperties();
        zeroServices.setMaxServices(0);
        assertThatThrownBy(zeroServices::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.max-services");
    }

    @Test
    void allowStaleRequiresLocalSnapshotDir() {
        DiscoveryProperties props = validProperties();
        props.setAllowStaleOnStartup(true);

        assertThatThrownBy(props::toSdkOptions)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.allow-stale-on-startup=true requires discovery.local-snapshot-dir");
    }

    @Test
    void autoRegistrationsReturnEmptyWhenDisabled() {
        DiscoveryProperties props = validProperties();
        props.setAutoRegister(false);
        props.setInstances(Collections.singletonList(registration("orders", "10.0.0.1", 8080)));

        assertThat(props.toAutoRegistrations()).isEmpty();
    }

    @Test
    void autoRegisterWithoutInstancesFailsFast() {
        DiscoveryProperties props = validProperties();
        props.setAutoRegister(true);

        assertThatThrownBy(props::toAutoRegistrations)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.auto-register=true requires at least one discovery.instances entry");
    }

    @Test
    void autoRegistrationsConvertInstancesToProto() {
        DiscoveryProperties props = validProperties();
        props.setAutoRegister(true);
        RegistrationProperties first = registration(" orders ", " 10.0.0.1 ", 8080);
        first.setMetadata(new LinkedHashMap<String, String>());
        first.getMetadata().put("tier", "core");
        RegistrationProperties second = registration("pay", "10.0.0.2", 9090);
        props.setInstances(Arrays.asList(first, second));

        List<InstanceRegistration> registrations = props.toAutoRegistrations();

        assertThat(registrations).hasSize(2);
        assertThat(registrations.get(0).getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(registrations.get(0).getHost()).isEqualTo("10.0.0.1");
        assertThat(registrations.get(0).getPort()).isEqualTo(8080);
        assertThat(registrations.get(0).getMetadataMap()).containsEntry("tier", "core");
        assertThat(registrations.get(1).getServiceKey().getServiceName()).isEqualTo("pay");
        assertThat(registrations.get(1).getServiceKey().getNamespace()).isEqualTo("default");
        assertThat(registrations.get(1).getServiceKey().getCluster()).isEqualTo("default");
    }

    @Test
    void autoRegistrationsRejectNullEntry() {
        DiscoveryProperties props = validProperties();
        props.setAutoRegister(true);
        props.setInstances(Collections.<RegistrationProperties>singletonList(null));

        assertThatThrownBy(props::toAutoRegistrations)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not contain null entries");
    }

    /** 构造仅含合法 endpoints 的最小配置。 */
    private static DiscoveryProperties validProperties() {
        DiscoveryProperties props = new DiscoveryProperties();
        props.setEndpoints(Collections.singletonList("host1:9090"));
        return props;
    }

    /** 构造一条最小合法实例声明。 */
    private static RegistrationProperties registration(String serviceName, String host, int port) {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setServiceName(serviceName);
        reg.setHost(host);
        reg.setPort(port);
        return reg;
    }
}
