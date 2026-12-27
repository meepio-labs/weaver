package com.meepio.middleware.weaver.server.spring.config;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.server.spring.lifecycle.WeaverServerLifecycle;
import com.meepio.middleware.weaver.server.spring.support.ServerEnabledCondition;
import com.meepio.middleware.weaver.server.spring.support.ServerPropertyBinder;
import com.meepio.middleware.weaver.server.spring.support.WeaverServerCompatibility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * 普通 Spring（Spring Framework）接入的配置类：通过 {@code @Import} 或组件扫描引入后，
 * 自动完成配置绑定、Discovery Node 创建与生命周期绑定。
 *
 * <p><b>典型用法：</b></p>
 * <pre>{@code
 * @Configuration
 * @Import(WeaverServerConfiguration.class)
 * class AppConfig { }
 * }</pre>
 *
 * <p>行为语义与 Spring Boot 自动装配及原生 {@code WeaverServerMain} 一致：读取 {@code weaver.server.*}；
 * 显式 {@code weaver.server.enabled=false} 时整个配置类不生效；{@code weaver.server.auto-startup} 控制是否随容器启动。</p>
 *
 * <p>仅使用 Spring Framework 5.3 与 6.x 共有的稳定 API（{@code @Configuration(proxyBeanMethods=false)}、
 * {@code @Conditional}、{@link ObjectProvider}），保证可同时运行在 Spring 5 与 Spring 6 环境。</p>
 *
 * @since 0.1.0
 */
@Configuration(proxyBeanMethods = false)
@Conditional(ServerEnabledCondition.class)
public class WeaverServerConfiguration {
    /** 配置与装配日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverServerConfiguration.class);

    /**
     * 从 Spring Environment 绑定 {@code weaver.server.*} 配置。
     *
     * @param environment Spring 环境
     * @return 绑定后的服务端配置对象
     */
    @Bean
    public WeaverServerProperties weaverServerProperties(Environment environment) {
        return ServerPropertyBinder.bind(environment, ServerPropertyBinder.DEFAULT_PREFIX);
    }

    /**
     * 创建 Discovery Node 服务实例（尚未启动；由生命周期 Bean 在容器刷新时启动）。
     *
     * <p>如果容器中存在 {@link RegistryConfig} 类型的 bean（业务自定义集中配置），优先使用它；
     * 否则使用 {@code RegistryConfig.defaults()}。同理，如果容器中存在 {@link Clock} bean，
     * 使用它参与 epoch 解析与运行时计时，否则使用系统时钟。</p>
     *
     * @param properties 服务端配置
     * @param registryConfigs 可选的集中配置 bean
     * @param clocks 可选的时钟 bean
     * @return 尚未启动的服务实例
     */
    @Bean
    public DiscoveryNodeServer weaverDiscoveryNodeServer(WeaverServerProperties properties,
                                                         ObjectProvider<RegistryConfig> registryConfigs,
                                                         ObjectProvider<Clock> clocks) {
        // 普通 Spring 没有 Boot 的版本守卫，这里输出环境信息便于排查 JDK/容器版本问题。
        LOGGER.info("Weaver Server Spring integration initializing: {}",
                WeaverServerCompatibility.describeEnvironment());
        RegistryConfig registryConfig = registryConfigs.getIfAvailable();
        if (registryConfig == null) {
            registryConfig = RegistryConfig.defaults();
        }
        Clock clock = clocks.getIfAvailable();
        if (clock == null) {
            clock = SystemClock.INSTANCE;
        }
        // toServerOptions 内部完成必填校验与 epoch 水位解析，失败时在容器刷新阶段 fail-fast。
        ServerOptions options = properties.toServerOptions(registryConfig, clock);
        return new DiscoveryNodeServer(options, clock);
    }

    /**
     * 把服务端生命周期绑定到 Spring 容器。
     *
     * @param server 上一步创建的服务实例
     * @param properties 服务端配置（提供 auto-startup）
     * @return SmartLifecycle 绑定
     */
    @Bean
    public WeaverServerLifecycle weaverServerLifecycle(DiscoveryNodeServer server,
                                                       WeaverServerProperties properties) {
        return new WeaverServerLifecycle(server, properties);
    }
}
