package com.meepio.middleware.weaver.sdk.spring.lifecycle;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverInProcessServer;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WeaverClientFactoryBean} 单元测试：覆盖传统 Spring XML/注解接入路径的
 * 配置解析（Environment 绑定与显式属性两种来源）、构造不自动启动、自动注册配置 fail-fast，
 * 以及 destroy 兜底关闭客户端的语义。
 */
class WeaverClientFactoryBeanTest {

    @Test
    void requiresEnvironmentOrProperties() {
        WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();

        assertThatThrownBy(factoryBean::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires either DiscoveryProperties or Spring Environment");
    }

    @Test
    void getObjectBeforeInitFails() {
        WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();

        assertThatThrownBy(factoryBean::getObject)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not been initialized");
    }

    @Test
    void bindsFromEnvironmentWithoutStartingClient() {
        try (WeaverInProcessServer server = new WeaverInProcessServer()) {
            Map<String, Object> source = new LinkedHashMap<String, Object>();
            source.put("discovery.endpoints", "in-process://weaver-factory");
            source.put("discovery.rpc-timeout", "2s");
            StandardEnvironment environment = new StandardEnvironment();
            environment.getPropertySources().addFirst(new MapPropertySource("test", source));

            WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();
            factoryBean.setEnvironment(environment);
            factoryBean.setChannelFactory(server.channelFactory());
            factoryBean.afterPropertiesSet();

            WeaverClient client = factoryBean.getObject();
            assertThat(client).isNotNull();
            // FactoryBean 只负责构造：必须保持未启动、未就绪，由 WeaverClientLifecycle 负责启停。
            assertThat(client.isReady()).isFalse();
            assertThat(client.isClosed()).isFalse();
            assertThat(factoryBean.isSingleton()).isTrue();
            assertThat(factoryBean.getObjectType()).isEqualTo(WeaverClient.class);
            assertThat(factoryBean.getObject()).isSameAs(client);

            factoryBean.destroy();
            assertThat(client.isClosed()).isTrue();
        }
    }

    @Test
    void usesInjectedPropertiesWhenPresent() {
        DiscoveryProperties properties = new DiscoveryProperties();
        properties.setEndpoints(java.util.Collections.singletonList("in-process://weaver-factory"));
        WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();
        factoryBean.setProperties(properties);
        // 未注入 Environment 也应可用，因为配置对象已显式提供。
        factoryBean.afterPropertiesSet();

        WeaverClient client = factoryBean.getObject();
        try {
            assertThat(client.options().endpoints()).containsExactly("in-process://weaver-factory");
        } finally {
            factoryBean.destroy();
        }
    }

    @Test
    void failsFastWhenAutoRegisterEnabledWithoutInstances() {
        DiscoveryProperties properties = new DiscoveryProperties();
        properties.setEndpoints(java.util.Collections.singletonList("in-process://weaver-factory"));
        properties.setAutoRegister(true);
        WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();
        factoryBean.setProperties(properties);

        assertThatThrownBy(factoryBean::afterPropertiesSet)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discovery.auto-register=true requires at least one discovery.instances entry");
    }

    @Test
    void destroyBeforeInitIsNoOp() {
        WeaverClientFactoryBean factoryBean = new WeaverClientFactoryBean();
        factoryBean.destroy();
        assertThat(factoryBean.getObjectType()).isEqualTo(WeaverClient.class);
    }
}
