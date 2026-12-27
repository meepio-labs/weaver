package com.meepio.middleware.weaver.sdk.spring.support;

import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.config.RegistrationProperties;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DiscoveryPropertyBinder} 单元测试：覆盖普通 Spring 场景下的属性绑定规则，
 * 包括逗号与索引两种 endpoints 写法、时长格式、布尔与整数解析、实例列表与元数据收集，
 * 以及非法值必须 fail-fast 的约束。
 */
class DiscoveryPropertyBinderTest {

    @Test
    void bindsAllScalarFieldsWithCommaSeparatedEndpoints() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.endpoints", " host1:9090 , host2:9090 ");
        source.put("discovery.enabled", "true");
        source.put("discovery.auto-startup", "false");
        source.put("discovery.client-id", "order-client");
        source.put("discovery.protocol-version", "2");
        source.put("discovery.reconnect-initial-delay", "250ms");
        source.put("discovery.reconnect-max-delay", "2s");
        source.put("discovery.rpc-timeout", "1m");
        source.put("discovery.retry-initial-delay", "100");
        source.put("discovery.retry-max-delay", "PT3S");
        source.put("discovery.max-snapshot-chunks", "128");
        source.put("discovery.local-snapshot-dir", "/tmp/weaver-cache");
        source.put("discovery.max-cache-bytes", "1048576");
        source.put("discovery.max-services", "32");
        source.put("discovery.cache-ttl", "1h");
        source.put("discovery.allow-stale-on-startup", "true");
        source.put("discovery.auto-register", "false");

        DiscoveryProperties props = DiscoveryPropertyBinder.bind(environment(source));

        assertThat(props.getEndpoints()).containsExactly("host1:9090", "host2:9090");
        assertThat(props.isEnabled()).isTrue();
        assertThat(props.isAutoStartup()).isFalse();
        assertThat(props.getClientId()).isEqualTo("order-client");
        assertThat(props.getProtocolVersion()).isEqualTo(2);
        assertThat(props.getReconnectInitialDelay()).isEqualTo(Duration.ofMillis(250L));
        assertThat(props.getReconnectMaxDelay()).isEqualTo(Duration.ofSeconds(2L));
        assertThat(props.getRpcTimeout()).isEqualTo(Duration.ofMinutes(1L));
        assertThat(props.getRetryInitialDelay()).isEqualTo(Duration.ofMillis(100L));
        assertThat(props.getRetryMaxDelay()).isEqualTo(Duration.ofSeconds(3L));
        assertThat(props.getMaxSnapshotChunks()).isEqualTo(128);
        assertThat(props.getLocalSnapshotDir()).isEqualTo("/tmp/weaver-cache");
        assertThat(props.getMaxCacheBytes()).isEqualTo(1_048_576L);
        assertThat(props.getMaxServices()).isEqualTo(32);
        assertThat(props.getCacheTtl()).isEqualTo(Duration.ofHours(1L));
        assertThat(props.isAllowStaleOnStartup()).isTrue();
        assertThat(props.isAutoRegister()).isFalse();
    }

    @Test
    void bindsIndexedEndpointsAndCamelCaseAliases() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.endpoints[0]", "host1:9090");
        source.put("discovery.endpoints[1]", "host2:9090");
        source.put("discovery.clientId", "camel-client");
        source.put("discovery.autoStartup", "false");
        source.put("discovery.reconnectMaxDelay", "7s");
        source.put("discovery.rpcTimeout", "9s");

        DiscoveryProperties props = DiscoveryPropertyBinder.bind(environment(source));

        assertThat(props.getEndpoints()).containsExactly("host1:9090", "host2:9090");
        assertThat(props.getClientId()).isEqualTo("camel-client");
        assertThat(props.isAutoStartup()).isFalse();
        assertThat(props.getReconnectMaxDelay()).isEqualTo(Duration.ofSeconds(7L));
        assertThat(props.getRpcTimeout()).isEqualTo(Duration.ofSeconds(9L));
    }

    @Test
    void bindsInstancesWithMetadata() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.endpoints", "host1:9090");
        source.put("discovery.instances[0].service-name", "orders");
        source.put("discovery.instances[0].namespace", "prod");
        source.put("discovery.instances[0].cluster", "bj");
        source.put("discovery.instances[0].host", "10.0.0.1");
        source.put("discovery.instances[0].port", "8080");
        source.put("discovery.instances[0].protocol", "http");
        source.put("discovery.instances[0].zone", "zone-a");
        source.put("discovery.instances[0].region", "region-a");
        source.put("discovery.instances[0].version", "1.2.3");
        source.put("discovery.instances[0].metadata.tier", "core");
        source.put("discovery.instances[0].metadata.owner", "trade");
        source.put("discovery.instances[1].serviceName", "pay");
        source.put("discovery.instances[1].host", "10.0.0.2");
        source.put("discovery.instances[1].port", "9090");

        DiscoveryProperties props = DiscoveryPropertyBinder.bind(environment(source));

        assertThat(props.getInstances()).hasSize(2);
        RegistrationProperties first = props.getInstances().get(0);
        assertThat(first.getServiceName()).isEqualTo("orders");
        assertThat(first.getNamespace()).isEqualTo("prod");
        assertThat(first.getCluster()).isEqualTo("bj");
        assertThat(first.getHost()).isEqualTo("10.0.0.1");
        assertThat(first.getPort()).isEqualTo(8080);
        assertThat(first.getProtocol()).isEqualTo("http");
        assertThat(first.getZone()).isEqualTo("zone-a");
        assertThat(first.getRegion()).isEqualTo("region-a");
        assertThat(first.getVersion()).isEqualTo("1.2.3");
        assertThat(first.getMetadata()).containsEntry("tier", "core").containsEntry("owner", "trade");
        RegistrationProperties second = props.getInstances().get(1);
        assertThat(second.getServiceName()).isEqualTo("pay");
        assertThat(second.getPort()).isEqualTo(9090);
        assertThat(second.getMetadata()).isEmpty();
        assertThat(second.getNamespace()).isEqualTo("default");
    }

    @Test
    void blankPrefixFallsBackToDiscovery() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.endpoints", "host1:9090");

        DiscoveryProperties props = DiscoveryPropertyBinder.bind(environment(source), "   ");

        assertThat(props.getEndpoints()).containsExactly("host1:9090");
    }

    @Test
    void parsesSupportedDurationFormats() {
        assertThat(DiscoveryPropertyBinder.parseDuration("500", "k")).isEqualTo(Duration.ofMillis(500L));
        assertThat(DiscoveryPropertyBinder.parseDuration("250ms", "k")).isEqualTo(Duration.ofMillis(250L));
        assertThat(DiscoveryPropertyBinder.parseDuration("2s", "k")).isEqualTo(Duration.ofSeconds(2L));
        assertThat(DiscoveryPropertyBinder.parseDuration("3m", "k")).isEqualTo(Duration.ofMinutes(3L));
        assertThat(DiscoveryPropertyBinder.parseDuration("1h", "k")).isEqualTo(Duration.ofHours(1L));
        assertThat(DiscoveryPropertyBinder.parseDuration("1d", "k")).isEqualTo(Duration.ofDays(1L));
        assertThat(DiscoveryPropertyBinder.parseDuration("PT5S", "k")).isEqualTo(Duration.ofSeconds(5L));
        assertThat(DiscoveryPropertyBinder.parseDuration("250MS", "k")).isEqualTo(Duration.ofMillis(250L));
    }

    @Test
    void rejectsInvalidDurationWithPropertyKey() {
        assertThatThrownBy(() -> DiscoveryPropertyBinder.parseDuration("abc", "discovery.rpc-timeout"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.rpc-timeout");
        assertThatThrownBy(() -> DiscoveryPropertyBinder.parseDuration("0s", "discovery.rpc-timeout"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.rpc-timeout");
        assertThatThrownBy(() -> DiscoveryPropertyBinder.parseDuration("-1s", "discovery.rpc-timeout"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.rpc-timeout");
        assertThatThrownBy(() -> DiscoveryPropertyBinder.parseDuration(" ", "discovery.rpc-timeout"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.rpc-timeout");
    }

    @Test
    void rejectsStrictBooleanTypos() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.enabled", "yes");

        assertThatThrownBy(() -> DiscoveryPropertyBinder.bind(environment(source)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.enabled");
    }

    @Test
    void rejectsInvalidIntegerWithPropertyKey() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.max-services", "many");

        assertThatThrownBy(() -> DiscoveryPropertyBinder.bind(environment(source)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.max-services");
    }

    @Test
    void rejectsNullEnvironment() {
        assertThatThrownBy(() -> DiscoveryPropertyBinder.bind(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("environment");
    }

    /** 构造仅包含测试属性源的 StandardEnvironment（测试属性优先级最高）。 */
    private static StandardEnvironment environment(Map<String, Object> source) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("test", source));
        return environment;
    }
}
