package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientLifecycle;
import com.meepio.middleware.weaver.sdk.spring.support.DiscoveryEnabledCondition;
import com.meepio.middleware.weaver.sdk.spring.support.DiscoveryPropertyBinder;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverCompatibility;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * 普通 Spring（Spring Framework）接入的配置类：通过 {@code @Import} 或组件扫描引入后，
 * 自动完成配置绑定、客户端创建与生命周期绑定。
 *
 * <p><b>典型用法：</b></p>
 * <pre>{@code
 * @Configuration
 * @Import(WeaverClientConfiguration.class)
 * class AppConfig { }
 * }</pre>
 *
 * <p>行为语义与 Spring Boot 自动装配一致：读取 {@code discovery.*}；显式
 * {@code discovery.enabled=false} 时整个配置类不生效；{@code discovery.auto-startup} 控制是否随容器启动。</p>
 *
 * <p>仅使用 Spring Framework 5.3 与 6.x 共有的稳定 API（{@code @Configuration(proxyBeanMethods=false)}、
 * {@code @Conditional}、{@link ObjectProvider}），保证可同时运行在 Spring 5 与 Spring 6 环境。</p>
 */
@Configuration(proxyBeanMethods = false)
@Conditional(DiscoveryEnabledCondition.class)
public class WeaverClientConfiguration {
    /** 配置与装配日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverClientConfiguration.class);

    /**
     * 从 Spring Environment 绑定 {@code discovery.*} 配置。
     *
     * @param environment Spring 环境
     * @return 绑定后的配置对象
     */
    @Bean
    public DiscoveryProperties discoveryProperties(Environment environment) {
        return DiscoveryPropertyBinder.bind(environment, DiscoveryPropertyBinder.DEFAULT_PREFIX);
    }

    /**
     * 创建 SDK 客户端（不负责启动，启动由 {@link WeaverClientLifecycle} 绑定容器生命周期）。
     *
     * <p>如果容器中存在 {@link ChannelFactory} 类型的 bean（例如测试注入 in-process 通道，
     * 或业务自定义 TLS/代理通道），优先使用它；否则使用 SDK 默认的 Netty 通道工厂。</p>
     *
     * @param properties 统一配置
     * @param channelFactories 可选的通道工厂 bean
     * @return 尚未启动的客户端
     */
    @Bean
    public WeaverClient weaverClient(DiscoveryProperties properties, ObjectProvider<ChannelFactory> channelFactories) {
        WeaverCompatibility.validateSpringRuntime();
        LOGGER.info("Weaver SDK Spring integration initializing: {}", WeaverCompatibility.describeEnvironment());
        SdkOptions options = properties.toSdkOptions();
        ChannelFactory factory = channelFactories.getIfAvailable();
        return factory == null ? new WeaverClient(options) : new WeaverClient(options, factory);
    }

    /**
     * 把客户端生命周期绑定到 Spring 容器。
     *
     * @param client 上一步创建的客户端
     * @param properties 统一配置（提供 auto-startup 与自动注册声明）
     * @return SmartLifecycle 绑定
     */
    @Bean
    public WeaverClientLifecycle weaverClientLifecycle(WeaverClient client, DiscoveryProperties properties) {
        return new WeaverClientLifecycle(client, properties);
    }
}
