package com.meepio.middleware.weaver.server.spring.boot3.autoconfigure;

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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code weaver-server-spring-boot3-starter} 自动装配测试：覆盖配置绑定、服务启停、禁用开关、
 * {code auto-startup=false}、缺失 node-id fail-fast、Boot 3 版本守卫与 AutoConfiguration.imports 注册。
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
        runner.withPropertyValues(
                        "weaver.server.node-id=boot3-test-node",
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
                });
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
                        "weaver.server.node-id=boot3-manual-node",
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

    /** Boot 3 starter 版本守卫与替换提示。 */
    @Test
    void bootVersionGuardMatchesBoot3Starter() {
        assertThat(WeaverServerCompatibility.springBootVersion()).startsWith("3.");
        assertThat(WeaverServerCompatibility.javaMajorVersion())
                .isGreaterThanOrEqualTo(WeaverServerCompatibility.BOOT3_MIN_JAVA_MAJOR);
        WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_3);
        assertThatThrownBy(() -> WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires Boot 2.x")
                .hasMessageContaining("weaver-server-spring-boot-starter");
    }

    /** AutoConfiguration.imports 正确注册自动配置类。 */
    @Test
    void autoConfigurationImportsRegistersAutoConfiguration() throws Exception {
        String resource = "META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports";
        InputStream in = getClass().getClassLoader().getResourceAsStream(resource);
        assertThat(in).as(resource).isNotNull();
        try {
            String content = new Scanner(in, "UTF-8").useDelimiter("\\A").next();
            assertThat(content).contains(WeaverServerAutoConfiguration.class.getName());
        } finally {
            in.close();
        }
    }
}
