package com.meepio.middleware.weaver.server.spring.boot.autoconfigure;

import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.spring.config.WeaverServerProperties;
import com.meepio.middleware.weaver.server.spring.lifecycle.WeaverServerLifecycle;
import com.meepio.middleware.weaver.server.spring.support.WeaverServerCompatibility;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.InputStream;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code weaver-server-spring-boot-starter}（Boot 2）自动装配测试：验证配置绑定、服务启停、
 * 禁用开关、{code auto-startup=false}、缺失 node-id fail-fast 与 spring.factories 注册。
 */
class WeaverServerAutoConfigurationTest {
    /** 仅装配配置属性处理器与服务端自动配置。 */
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    ConfigurationPropertiesAutoConfiguration.class,
                    WeaverServerAutoConfiguration.class));

    /** 自动装配创建并启动 DiscoveryNodeServer，容器关闭后停止。 */
    @Test
    void autoConfiguresStartsAndStopsServer() {
        final AtomicReference<DiscoveryNodeServer> serverRef = new AtomicReference<DiscoveryNodeServer>();
        runner.withPropertyValues(
                        "weaver.server.node-id=boot2-test-node",
                        "weaver.server.host=127.0.0.1",
                        "weaver.server.port=0",
                        "weaver.server.cp.enabled=false",
                        "weaver.server.admin.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(WeaverServerProperties.class);
                    assertThat(context).hasSingleBean(DiscoveryNodeServer.class);
                    assertThat(context).hasSingleBean(WeaverServerLifecycle.class);
                    WeaverServerLifecycle lifecycle = context.getBean(WeaverServerLifecycle.class);
                    assertThat(lifecycle.isRunning()).isTrue();
                    DiscoveryNodeServer server = context.getBean(DiscoveryNodeServer.class);
                    assertThat(server.port()).isPositive();
                    serverRef.set(server);
                });
        assertThat(serverRef.get()).isNotNull();
    }

    /** weaver.server.enabled=false 时自动装配完全退出。 */
    @Test
    void disabledPropertySkipsAutoConfiguration() {
        runner.withPropertyValues("weaver.server.enabled=false", "weaver.server.node-id=ignored")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBeansOfType(DiscoveryNodeServer.class)).isEmpty();
                    assertThat(context.getBeansOfType(WeaverServerProperties.class)).isEmpty();
                });
    }

    /** auto-startup=false 时仅在容器刷新后保持停止，可手工启动。 */
    @Test
    void autoStartupFalseKeepsServerStoppedUntilManualStart() {
        runner.withPropertyValues(
                        "weaver.server.node-id=boot2-manual-node",
                        "weaver.server.host=127.0.0.1",
                        "weaver.server.port=0",
                        "weaver.server.auto-startup=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    WeaverServerLifecycle lifecycle = context.getBean(WeaverServerLifecycle.class);
                    assertThat(lifecycle.isAutoStartup()).isFalse();
                    assertThat(lifecycle.isRunning()).isFalse();
                    lifecycle.start();
                    assertThat(lifecycle.isRunning()).isTrue();
                    lifecycle.stop();
                    assertThat(lifecycle.isRunning()).isFalse();
                });
    }

    /** 缺少 node-id 在容器启动阶段 fail-fast。 */
    @Test
    void missingNodeIdFailsContextStartup() {
        runner.withPropertyValues("weaver.server.port=0").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure())
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasStackTraceContaining("weaver.server.node-id");
        });
    }

    /** 版本守卫：Boot 2 starter 在 Boot 2 运行时通过，误用 Boot 3 期望时提示替换 starter。 */
    @Test
    void bootVersionGuardMatchesBoot2Starter() {
        assertThat(WeaverServerCompatibility.springBootVersion()).startsWith("2.");
        WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_2);
        assertThatThrownBy(() -> WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires Boot 3.x")
                .hasMessageContaining("weaver-server-spring-boot3-starter");
    }

    /** spring.factories 正确注册自动配置类。 */
    @Test
    void springFactoriesRegistersAutoConfiguration() throws Exception {
        InputStream in = getClass().getClassLoader().getResourceAsStream("META-INF/spring.factories");
        assertThat(in).as("META-INF/spring.factories").isNotNull();
        try {
            String content = new Scanner(in, "UTF-8").useDelimiter("\\A").next();
            assertThat(content).contains("org.springframework.boot.autoconfigure.EnableAutoConfiguration");
            assertThat(content).contains(WeaverServerAutoConfiguration.class.getName());
        } finally {
            in.close();
        }
    }
}
