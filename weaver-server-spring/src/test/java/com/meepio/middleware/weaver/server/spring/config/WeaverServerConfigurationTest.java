package com.meepio.middleware.weaver.server.spring.config;

import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.spring.lifecycle.WeaverServerLifecycle;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 普通 Spring 接入集成测试：使用 {@link AnnotationConfigApplicationContext} 注册
 * {@link WeaverServerConfiguration}，验证配置绑定、Bean 装配、SmartLifecycle 自动启停、
 * enabled 开关、auto-startup=false 与缺失必填配置 fail-fast。
 */
class WeaverServerConfigurationTest {
    /** 自动装配创建并启动 DiscoveryNodeServer，容器关闭后停止。 */
    @Test
    void autoConfiguresStartsAndStopsServer() {
        Map<String, Object> source = baseSource("spring-node-1");
        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        WeaverServerLifecycle lifecycle = context.getBean(WeaverServerLifecycle.class);
        try {
            assertThat(context.getBeansOfType(WeaverServerProperties.class)).hasSize(1);
            assertThat(context.getBeansOfType(DiscoveryNodeServer.class)).hasSize(1);
            assertThat(context.getBeansOfType(WeaverServerLifecycle.class)).hasSize(1);
            DiscoveryNodeServer server = context.getBean(DiscoveryNodeServer.class);
            assertThat(lifecycle.isRunning()).isTrue();
            assertThat(server.port()).isPositive();
        } finally {
            context.close();
        }
        // close 后生命周期应处于停止状态。
        assertThat(lifecycle.isRunning()).isFalse();
    }

    /** weaver.server.enabled=false 时整个配置类不生效。 */
    @Test
    void disabledSkipsAllBeans() {
        Map<String, Object> source = baseSource("ignored-node");
        source.put("weaver.server.enabled", "false");
        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        try {
            assertThat(context.getBeansOfType(DiscoveryNodeServer.class)).isEmpty();
            assertThat(context.getBeansOfType(WeaverServerProperties.class)).isEmpty();
            assertThat(context.getBeansOfType(WeaverServerLifecycle.class)).isEmpty();
        } finally {
            context.close();
        }
    }

    /** auto-startup=false 时仅创建不启动，可由业务手工启停生命周期。 */
    @Test
    void autoStartupFalseKeepsServerStoppedUntilManualStart() {
        Map<String, Object> source = baseSource("manual-node");
        source.put("weaver.server.auto-startup", "false");
        AnnotationConfigApplicationContext context = newContext(source);
        context.refresh();
        try {
            WeaverServerLifecycle lifecycle = context.getBean(WeaverServerLifecycle.class);
            assertThat(lifecycle.isAutoStartup()).isFalse();
            assertThat(lifecycle.isRunning()).isFalse();
            lifecycle.start();
            assertThat(lifecycle.isRunning()).isTrue();
            lifecycle.stop();
            assertThat(lifecycle.isRunning()).isFalse();
        } finally {
            context.close();
        }
    }

    /** 缺少 node-id 在容器刷新阶段 fail-fast，错误信息包含配置键。 */
    @Test
    void missingNodeIdFailsContextRefreshFast() {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("weaver.server.host", "127.0.0.1");
        source.put("weaver.server.port", "0");
        AnnotationConfigApplicationContext context = newContext(source);
        try {
            assertThatThrownBy(context::refresh)
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasStackTraceContaining("weaver.server.node-id");
        } finally {
            context.close();
        }
    }

    /** 构造基础测试属性：回环地址 + 临时端口 + 关闭 CP/管理面，避免端口占用与磁盘副作用。 */
    private static Map<String, Object> baseSource(String nodeId) {
        Map<String, Object> source = new LinkedHashMap<String, Object>();
        source.put("weaver.server.node-id", nodeId);
        source.put("weaver.server.host", "127.0.0.1");
        source.put("weaver.server.port", "0");
        source.put("weaver.server.cp.enabled", "false");
        source.put("weaver.server.admin.enabled", "false");
        return source;
    }

    /** 创建（尚未 refresh）一个注册了 {@link WeaverServerConfiguration} 的 Spring 容器。 */
    private static AnnotationConfigApplicationContext newContext(Map<String, Object> properties) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(WeaverServerConfiguration.class);
        return context;
    }
}
