package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientLifecycle;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverInProcessServer;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 普通 Spring 接入集成测试：使用 {@link AnnotationConfigApplicationContext} 注册
 * {@link WeaverClientConfiguration}，通过真实 in-process Discovery Node 验证
 * 配置绑定、Bean 装配、SmartLifecycle 自动启停、自动注册、enabled 开关与配置校验失败路径。
 */
class WeaverClientConfigurationTest {
    /** 测试服务键：default/orders/default。 */
    private static final ServiceKey ORDERS = ServiceKey.newBuilder()
            .setNamespace("default").setServiceName("orders").setCluster("default").build();

    /** 真实 in-process Discovery Node 测试夹具。 */
    private WeaverInProcessServer server;

    /** 每个用例启动独立服务端，避免状态串扰。 */
    @BeforeEach
    void setUp() {
        server = new WeaverInProcessServer();
    }

    /** 停止服务端，释放线程与 in-process 资源。 */
    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void autoStartsAndAutoRegistersConfiguredInstances() {
        Map<String, Object> source = baseSource();
        source.put("discovery.auto-register", "true");
        source.put("discovery.instances[0].service-name", "orders");
        source.put("discovery.instances[0].host", "10.0.0.1");
        source.put("discovery.instances[0].port", "8080");
        source.put("discovery.instances[0].version", "1.0.0");
        source.put("discovery.instances[0].metadata.tier", "core");

        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        WeaverClient client = context.getBean(WeaverClient.class);
        WeaverClientLifecycle lifecycle = context.getBean(WeaverClientLifecycle.class);
        try {
            assertThat(lifecycle.isRunning()).isTrue();
            assertThat(client.isReady()).isTrue();
            assertThat(client.sessionId()).isNotBlank();

            ServiceViewSnapshot snapshot = client.fetchServiceSnapshot(ORDERS);
            assertThat(snapshot.instances()).hasSize(1);
            assertThat(snapshot.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
            assertThat(snapshot.instances().get(0).getKey().getPort()).isEqualTo(8080);
            assertThat(snapshot.instances().get(0).getMetadataMap()).containsEntry("tier", "core");
        } finally {
            context.close();
        }
        // 容器关闭会通过 SmartLifecycle 关闭客户端。
        assertThat(client.isClosed()).isTrue();
    }

    @Test
    void autoStartupFalseLeavesClientCreatedButStopped() {
        Map<String, Object> source = baseSource();
        source.put("discovery.auto-startup", "false");

        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        try {
            WeaverClient client = context.getBean(WeaverClient.class);
            WeaverClientLifecycle lifecycle = context.getBean(WeaverClientLifecycle.class);
            assertThat(lifecycle.isAutoStartup()).isFalse();
            assertThat(lifecycle.isRunning()).isFalse();
            assertThat(client.isReady()).isFalse();

            // 业务可以手工启动生命周期。
            lifecycle.start();
            assertThat(lifecycle.isRunning()).isTrue();
            assertThat(client.isReady()).isTrue();
        } finally {
            context.close();
        }
    }

    @Test
    void disabledSkipsAllBeans() {
        Map<String, Object> source = baseSource();
        source.put("discovery.enabled", "false");

        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        try {
            assertThat(context.getBeansOfType(WeaverClient.class)).isEmpty();
            assertThat(context.getBeansOfType(WeaverClientLifecycle.class)).isEmpty();
            assertThat(context.getBeansOfType(DiscoveryProperties.class)).isEmpty();
        } finally {
            context.close();
        }
    }

    @Test
    void missingEndpointsFailsContextRefreshFast() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.rpc-timeout", "2s");
        AnnotationConfigApplicationContext context = newContext(source);

        assertThatThrownBy(context::refresh)
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("discovery.endpoints must not be empty");
        context.close();
    }

    /** 构造基础测试属性：仅包含指向 in-process 服务端的 endpoint 与较短超时。 */
    private static Map<String, Object> baseSource() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("discovery.endpoints", "in-process://weaver-spring");
        source.put("discovery.client-id", "spring-e2e-client");
        source.put("discovery.rpc-timeout", "3s");
        source.put("discovery.reconnect-initial-delay", "20ms");
        source.put("discovery.reconnect-max-delay", "100ms");
        source.put("discovery.retry-initial-delay", "20ms");
        source.put("discovery.retry-max-delay", "100ms");
        return source;
    }

    /** 创建（尚未 refresh）一个注册了 Weaver 配置与可选通道工厂的 Spring 容器。 */
    private AnnotationConfigApplicationContext newContext(Map<String, Object> properties) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.registerBean(ChannelFactory.class, () -> server.channelFactory());
        context.register(WeaverClientConfiguration.class);
        return context;
    }
}
