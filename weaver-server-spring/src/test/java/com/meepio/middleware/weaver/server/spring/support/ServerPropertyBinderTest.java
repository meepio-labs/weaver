package com.meepio.middleware.weaver.server.spring.support;

import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.server.spring.config.WeaverServerProperties;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ServerPropertyBinder} 单测：覆盖默认值、全字段映射、逗号/索引列表写法、驼峰别名与非法值 fail-fast。
 */
class ServerPropertyBinderTest {
    /** 空环境绑定：保留配置对象默认值（node-id 为空，等待后续语义校验 fail-fast）。 */
    @Test
    void bindsDefaultsWhenNoPropertiesPresent() {
        WeaverServerProperties props = ServerPropertyBinder.bind(new StandardEnvironment());

        assertThat(props.isEnabled()).isTrue();
        assertThat(props.isAutoStartup()).isTrue();
        assertThat(props.getNodeId()).isNull();
        assertThat(props.getHost()).isEqualTo(ServerOptions.DEFAULT_HOST);
        assertThat(props.getPort()).isEqualTo(ServerOptions.DEFAULT_PORT);
        assertThat(props.getSeeds()).isEmpty();
        assertThat(props.getCp().isEnabled()).isFalse();
        assertThat(props.getCp().getPeers()).isEmpty();
        assertThat(props.getAdmin().isEnabled()).isFalse();
        assertThat(props.getAdmin().getTokens()).isEmpty();
    }

    /** 全字段映射：顶层、CP、管理面与逗号分隔列表全部正确绑定。 */
    @Test
    void bindsAllPropertiesWithCommaSeparatedLists() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("weaver.server.node-id", "spring-node-1");
        source.put("weaver.server.host", "127.0.0.1");
        source.put("weaver.server.port", "19090");
        source.put("weaver.server.advertise-host", "10.0.0.1");
        source.put("weaver.server.epoch", "123456789");
        source.put("weaver.server.up-epoch", "7");
        source.put("weaver.server.data-dir", "/tmp/weaver-node");
        source.put("weaver.server.auto-startup", "false");
        source.put("weaver.server.seeds", "node-1=10.0.0.1:9090, node-2=10.0.0.2:9090");
        source.put("weaver.server.cp.enabled", "true");
        source.put("weaver.server.cp.data-dir", "/tmp/weaver-cp");
        source.put("weaver.server.cp.group-id", "demo-cp");
        source.put("weaver.server.cp.peer-id", "127.0.0.1:19092");
        source.put("weaver.server.cp.peers", "127.0.0.1:19092,10.0.0.2:19092");
        source.put("weaver.server.admin.enabled", "true");
        source.put("weaver.server.admin.host", "127.0.0.1");
        source.put("weaver.server.admin.port", "19091");
        source.put("weaver.server.admin.tokens", "viewer:VIEWER:t1,ops:OPERATOR:t2");
        source.put("weaver.server.admin.audit-file", "/tmp/weaver-audit.jsonl");

        WeaverServerProperties props = ServerPropertyBinder.bind(environment(source));

        assertThat(props.isAutoStartup()).isFalse();
        assertThat(props.getNodeId()).isEqualTo("spring-node-1");
        assertThat(props.getHost()).isEqualTo("127.0.0.1");
        assertThat(props.getPort()).isEqualTo(19090);
        assertThat(props.getAdvertiseHost()).isEqualTo("10.0.0.1");
        assertThat(props.getEpoch()).isEqualTo(123456789L);
        assertThat(props.getUpEpoch()).isEqualTo(7L);
        assertThat(props.getDataDir()).isEqualTo("/tmp/weaver-node");
        assertThat(props.getSeeds()).containsExactly("node-1=10.0.0.1:9090", "node-2=10.0.0.2:9090");
        assertThat(props.getCp().isEnabled()).isTrue();
        assertThat(props.getCp().getDataDir()).isEqualTo("/tmp/weaver-cp");
        assertThat(props.getCp().getGroupId()).isEqualTo("demo-cp");
        assertThat(props.getCp().getPeerId()).isEqualTo("127.0.0.1:19092");
        assertThat(props.getCp().getPeers()).containsExactly("127.0.0.1:19092", "10.0.0.2:19092");
        assertThat(props.getAdmin().isEnabled()).isTrue();
        assertThat(props.getAdmin().getHost()).isEqualTo("127.0.0.1");
        assertThat(props.getAdmin().getPort()).isEqualTo(19091);
        assertThat(props.getAdmin().getTokens()).containsExactly("viewer:VIEWER:t1", "ops:OPERATOR:t2");
        assertThat(props.getAdmin().getAuditFile()).isEqualTo("/tmp/weaver-audit.jsonl");
    }

    /** 索引列表与驼峰别名写法：兼容 Spring Boot 常见的配置写法。 */
    @Test
    void bindsIndexedListsAndCamelCaseAliases() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("weaver.server.nodeId", "camel-node");
        source.put("weaver.server.port", "19090");
        source.put("weaver.server.seeds[0]", "node-1=10.0.0.1:9090");
        source.put("weaver.server.seeds[1]", "node-2=10.0.0.2:9090");
        source.put("weaver.server.admin.tokens[0]", "viewer:VIEWER:t1");
        source.put("weaver.server.admin.tokens[1]", "ops:OPERATOR:t2");
        source.put("weaver.server.cp.enabled", "false");

        WeaverServerProperties props = ServerPropertyBinder.bind(environment(source));

        assertThat(props.getNodeId()).isEqualTo("camel-node");
        assertThat(props.getSeeds()).containsExactly("node-1=10.0.0.1:9090", "node-2=10.0.0.2:9090");
        assertThat(props.getAdmin().getTokens()).containsExactly("viewer:VIEWER:t1", "ops:OPERATOR:t2");
    }

    /** 非法布尔/数字属性在绑定阶段直接抛错，并携带配置键名便于定位。 */
    @Test
    void rejectsInvalidScalarValues() {
        Map<String, Object> badBoolean = new LinkedHashMap<String, Object>();
        badBoolean.put("weaver.server.enabled", "maybe");
        assertThatThrownBy(() -> ServerPropertyBinder.bind(environment(badBoolean)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.server.enabled");

        Map<String, Object> badInt = new LinkedHashMap<String, Object>();
        badInt.put("weaver.server.port", "abc");
        assertThatThrownBy(() -> ServerPropertyBinder.bind(environment(badInt)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.server.port");

        Map<String, Object> badLong = new LinkedHashMap<String, Object>();
        badLong.put("weaver.server.epoch", "x");
        assertThatThrownBy(() -> ServerPropertyBinder.bind(environment(badLong)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weaver.server.epoch");
    }

    /** 自定义前缀绑定：供多实例/隔离测试等高级场景使用。 */
    @Test
    void bindsWithCustomPrefix() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("custom.node-id", "custom-node");
        source.put("custom.port", "19190");

        WeaverServerProperties props = ServerPropertyBinder.bind(environment(source), "custom");

        assertThat(props.getNodeId()).isEqualTo("custom-node");
        assertThat(props.getPort()).isEqualTo(19190);
    }

    /** 构造包含指定 Map 属性源的 Spring Environment。 */
    private static StandardEnvironment environment(Map<String, Object> source) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("test", source));
        return environment;
    }
}
