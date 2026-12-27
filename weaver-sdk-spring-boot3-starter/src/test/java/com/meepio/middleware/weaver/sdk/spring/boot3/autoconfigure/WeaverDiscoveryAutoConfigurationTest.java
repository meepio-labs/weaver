package com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientLifecycle;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverCompatibility;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.InputStream;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Spring Boot 3.x 自动装配测试：语义与 Boot 2 starter 等价，额外验证 Boot 3 主版本探测、
 * {@code AutoConfiguration.imports} 注册入口与 JDK 17 运行要求。
 */
class WeaverDiscoveryAutoConfigurationTest {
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
    void autoConfiguresStartsAndAutoRegisters() {
        final AtomicReference<WeaverClient> captured = new AtomicReference<WeaverClient>();
        runner()
                .withPropertyValues(
                        "discovery.endpoints=in-process://weaver-boot3",
                        "discovery.auto-register=true",
                        "discovery.instances[0].service-name=orders",
                        "discovery.instances[0].host=10.0.0.1",
                        "discovery.instances[0].port=8080",
                        "discovery.instances[0].version=1.0.0",
                        "discovery.instances[0].metadata.tier=core",
                        "discovery.rpc-timeout=3s",
                        "discovery.reconnect-initial-delay=20ms",
                        "discovery.reconnect-max-delay=100ms",
                        "discovery.retry-initial-delay=20ms",
                        "discovery.retry-max-delay=100ms")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DiscoveryProperties.class);
                    assertThat(context).hasSingleBean(WeaverClient.class);
                    assertThat(context).hasSingleBean(WeaverClientLifecycle.class);
                    assertThat(context).hasBean("weaverDiscoveryHealthIndicator");

                    WeaverClient client = context.getBean(WeaverClient.class);
                    WeaverClientLifecycle lifecycle = context.getBean(WeaverClientLifecycle.class);
                    assertThat(lifecycle.isRunning()).isTrue();
                    assertThat(client.isReady()).isTrue();
                    assertThat(client.sessionId()).isNotBlank();

                    ServiceViewSnapshot snapshot = client.fetchServiceSnapshot(ORDERS);
                    assertThat(snapshot.instances()).hasSize(1);
                    assertThat(snapshot.instances().get(0).getKey().getHost()).isEqualTo("10.0.0.1");
                    assertThat(snapshot.instances().get(0).getMetadataMap()).containsEntry("tier", "core");

                    HealthIndicator indicator =
                            context.getBean("weaverDiscoveryHealthIndicator", HealthIndicator.class);
                    assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
                    assertThat(indicator.health().getDetails()).containsEntry("ready", true);
                    captured.set(client);
                });
        // ApplicationContextRunner 在 run 结束后关闭容器，SmartLifecycle 应关闭客户端。
        assertThat(captured.get().isClosed()).isTrue();
    }

    @Test
    void disabledPropertySkipsAllAutoConfiguration() {
        runner()
                .withPropertyValues("discovery.enabled=false", "discovery.endpoints=in-process://weaver-boot3")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBeansOfType(WeaverClient.class)).isEmpty();
                    assertThat(context.getBeansOfType(WeaverClientLifecycle.class)).isEmpty();
                    assertThat(context.getBeansOfType(DiscoveryProperties.class)).isEmpty();
                    assertThat(context).doesNotHaveBean("weaverDiscoveryHealthIndicator");
                });
    }

    @Test
    void autoStartupFalseKeepsClientStoppedUntilManualStart() {
        runner()
                .withPropertyValues(
                        "discovery.endpoints=in-process://weaver-boot3",
                        "discovery.auto-startup=false",
                        "discovery.rpc-timeout=3s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    WeaverClient client = context.getBean(WeaverClient.class);
                    WeaverClientLifecycle lifecycle = context.getBean(WeaverClientLifecycle.class);
                    HealthIndicator indicator =
                            context.getBean("weaverDiscoveryHealthIndicator", HealthIndicator.class);

                    assertThat(lifecycle.isAutoStartup()).isFalse();
                    assertThat(lifecycle.isRunning()).isFalse();
                    assertThat(client.isReady()).isFalse();
                    assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

                    lifecycle.start();
                    assertThat(lifecycle.isRunning()).isTrue();
                    assertThat(client.isReady()).isTrue();
                    assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
                });
    }

    @Test
    void missingEndpointsFailsContextStartup() {
        runner()
                .withPropertyValues("discovery.rpc-timeout=3s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalArgumentException.class)
                            .hasStackTraceContaining("discovery.endpoints must not be empty");
                });
    }

    @Test
    void userProvidedClientBeanBacksOffAutoConfiguration() {
        final WeaverClient custom = new WeaverClient(
                com.meepio.middleware.weaver.sdk.config.SdkOptions.forEndpoint("in-process://custom"));
        try {
            runner()
                    .withBean(WeaverClient.class, () -> custom)
                    .withPropertyValues(
                            "discovery.endpoints=in-process://weaver-boot3",
                            "discovery.auto-startup=false")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        assertThat(context.getBean(WeaverClient.class)).isSameAs(custom);
                    });
        } finally {
            custom.close();
        }
    }

    @Test
    void bootVersionDetectionMatchesBoot3Starter() {
        assertThat(WeaverCompatibility.springBootVersion()).startsWith("3.");
        assertThat(WeaverCompatibility.parseMajorVersion(WeaverCompatibility.springBootVersion()))
                .isEqualTo(WeaverCompatibility.BOOT_MAJOR_3);
        assertThat(WeaverCompatibility.javaMajorVersion())
                .isGreaterThanOrEqualTo(WeaverCompatibility.BOOT3_MIN_JAVA_MAJOR);
        // Boot 3 starter 在 Boot 3 运行时通过校验；误用于 Boot 2 预期时必须给出明确替换指引。
        WeaverCompatibility.validateSpringBootMajor(WeaverCompatibility.BOOT_MAJOR_3);
        assertThatThrownBy(() -> WeaverCompatibility.validateSpringBootMajor(WeaverCompatibility.BOOT_MAJOR_2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires Spring Boot 2.x")
                .hasMessageContaining("weaver-sdk-spring-boot-starter");
    }

    @Test
    void autoConfigurationImportsRegistersAutoConfiguration() throws Exception {
        String resource = "META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports";
        InputStream in = getClass().getClassLoader().getResourceAsStream(resource);
        assertThat(in).as(resource).isNotNull();
        try {
            String content = new Scanner(in, "UTF-8").useDelimiter("\\A").next();
            assertThat(content).contains(WeaverDiscoveryAutoConfiguration.class.getName());
        } finally {
            in.close();
        }
    }

    /** 创建仅装配配置属性处理器与 Weaver 自动配置的测试运行器，并注入 in-process 通道工厂。 */
    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        ConfigurationPropertiesAutoConfiguration.class,
                        WeaverDiscoveryAutoConfiguration.class))
                .withBean(ChannelFactory.class, server::channelFactory);
    }
}
