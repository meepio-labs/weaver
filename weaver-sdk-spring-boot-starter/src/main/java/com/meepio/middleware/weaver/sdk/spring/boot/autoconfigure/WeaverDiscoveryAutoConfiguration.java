package com.meepio.middleware.weaver.sdk.spring.boot.autoconfigure;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientLifecycle;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverCompatibility;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot 2.x 自动装配：引入 starter 即读取 {@code discovery.*} 配置，创建
 * {@link WeaverClient} 并绑定容器生命周期。
 *
 * <p><b>装配规则（对齐设计基线 §10.5 / §20.5）：</b></p>
 * <ul>
 *   <li>只用 Boot 2.7 与 Boot 3.x 共有的注解与写法，启动时做 Boot 主版本校验，
 *       版本不匹配给出明确异常而不是 {@code NoClassDefFoundError}；</li>
 *   <li>{@code discovery.enabled=false} 时整个自动装配退出（不创建任何 Weaver Bean）；</li>
 *   <li>{@code discovery.auto-startup=false} 时创建客户端但不随容器自动启动，由业务手工启停；</li>
 *   <li>所有 Bean 均带 {@code @ConditionalOnMissingBean}，业务可自定义覆盖；</li>
 *   <li>可选 Actuator 健康指示放在独立嵌套配置类中，通过 {@code @ConditionalOnClass} 隔离，
 *       业务未引入 Actuator 时不会触发 {@code NoClassDefFoundError}。</li>
 * </ul>
 *
 * <p>注册入口：META-INF/spring.factories（Boot 2.x 约定）。</p>
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(WeaverClient.class)
@ConditionalOnProperty(prefix = "discovery", name = "enabled", havingValue = "true", matchIfMissing = true)
public class WeaverDiscoveryAutoConfiguration {
    /** 自动装配日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverDiscoveryAutoConfiguration.class);

    /**
     * 绑定 {@code discovery.*} 配置。
     *
     * @return 统一配置 Bean
     */
    @Bean
    @ConfigurationProperties(prefix = "discovery")
    @ConditionalOnMissingBean
    public DiscoveryProperties discoveryProperties() {
        return new DiscoveryProperties();
    }

    /**
     * 创建 SDK 客户端；优先使用容器中可选的 {@link ChannelFactory} Bean。
     *
     * <p>创建前先做 Spring Boot 主版本校验，确保 Boot 2 starter 不会被误用于 Boot 3 应用。</p>
     *
     * @param properties 统一配置
     * @param channelFactories 可选通道工厂
     * @return 创建好的客户端（由生命周期 Bean 负责启动）
     */
    @Bean
    @ConditionalOnMissingBean
    public WeaverClient weaverClient(DiscoveryProperties properties,
                                     ObjectProvider<ChannelFactory> channelFactories) {
        WeaverCompatibility.validateSpringBootMajor(WeaverCompatibility.BOOT_MAJOR_2);
        LOGGER.info("Weaver SDK Spring Boot 2 starter initializing: {}",
                WeaverCompatibility.describeEnvironment());
        SdkOptions options = properties.toSdkOptions();
        ChannelFactory factory = channelFactories.getIfAvailable();
        return factory == null ? new WeaverClient(options) : new WeaverClient(options, factory);
    }

    /**
     * 绑定客户端生命周期（SmartLifecycle），容器刷新完成后自动启动。
     *
     * @param client 上一步创建的客户端
     * @param properties 统一配置
     * @return 生命周期绑定 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public WeaverClientLifecycle weaverClientLifecycle(WeaverClient client, DiscoveryProperties properties) {
        return new WeaverClientLifecycle(client, properties);
    }

    /**
     * 可选 Actuator 健康指示配置：仅当 classpath 存在 Actuator 的 {@link HealthIndicator} 时生效。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator.class)
    static class HealthIndicatorConfiguration {
        /**
         * 暴露 Weaver 客户端健康指示器：客户端就绪（会话已建立）为 UP，否则为 DOWN。
         *
         * @param client SDK 客户端
         * @param lifecycle 生命周期绑定
         * @return 健康指示器
         */
        @Bean
        @ConditionalOnMissingBean(name = "weaverDiscoveryHealthIndicator")
        public HealthIndicator weaverDiscoveryHealthIndicator(WeaverClient client,
                                                              WeaverClientLifecycle lifecycle) {
            return new WeaverDiscoveryHealthIndicator(client, lifecycle);
        }
    }
}
