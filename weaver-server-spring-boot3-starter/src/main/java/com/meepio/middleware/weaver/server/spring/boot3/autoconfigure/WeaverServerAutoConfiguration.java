package com.meepio.middleware.weaver.server.spring.boot3.autoconfigure;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.server.spring.config.WeaverServerProperties;
import com.meepio.middleware.weaver.server.spring.lifecycle.WeaverServerLifecycle;
import com.meepio.middleware.weaver.server.spring.support.WeaverServerCompatibility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot 3.x 服务端自动装配：语义与 Boot 2 starter 等价，独立制品、独立包名，避免同一 FQCN 冲突。
 *
 * <p>复用 {@code weaver-server-spring} 中只使用 Spring 5.3/6.x 公共 API 编写的属性映射与 
 * {@link WeaverServerLifecycle} 生命周期绑定；本模块仅负责 Boot 3 自动配置入口、Boot 主版本校验与 
 * {@code AutoConfiguration.imports} 注册。</p>
 *
 * @since 0.1.0
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass({DiscoveryNodeServer.class, ServerOptions.class})
@ConditionalOnProperty(prefix = "weaver.server", name = "enabled", havingValue = "true", matchIfMissing = true)
public class WeaverServerAutoConfiguration {
    /** 自动装配日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverServerAutoConfiguration.class);

    /**
     * 绑定 {@code weaver.server.*} 配置。
     *
     * @return 服务端配置 Bean
     */
    @Bean
    @ConfigurationProperties(prefix = "weaver.server")
    @ConditionalOnMissingBean
    public WeaverServerProperties weaverServerProperties() {
        return new WeaverServerProperties();
    }

    /**
     * 提供默认集中配置；业务可声明自己的 {@link RegistryConfig} Bean 覆盖。
     *
     * @return 默认不可变配置
     */
    @Bean
    @ConditionalOnMissingBean
    public RegistryConfig weaverServerRegistryConfig() {
        return RegistryConfig.defaults();
    }

    /**
     * 创建 Discovery Node 服务实例（尚未启动；由生命周期 Bean 在容器刷新时启动）。
     *
     * @param properties     服务端配置
     * @param registryConfig 集中配置
     * @param clocks         可选注入时钟（未提供时使用系统时钟）
     * @return Discovery Node 服务实例
     */
    @Bean
    @ConditionalOnMissingBean
    public DiscoveryNodeServer weaverDiscoveryNodeServer(WeaverServerProperties properties,
                                                         RegistryConfig registryConfig,
                                                         ObjectProvider<Clock> clocks) {
        WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_3);
        LOGGER.info("Weaver Server Spring Boot 3 starter initializing: {}",
                WeaverServerCompatibility.describeEnvironment());
        Clock clock = clocks.getIfAvailable();
        if (clock == null) {
            clock = SystemClock.INSTANCE;
        }
        ServerOptions options = properties.toServerOptions(registryConfig, clock);
        return new DiscoveryNodeServer(options, clock);
    }

    /**
     * 绑定 Discovery Node 生命周期（SmartLifecycle）。
     *
     * @param server     服务实例
     * @param properties 服务端配置
     * @return 生命周期绑定 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public WeaverServerLifecycle weaverServerLifecycle(DiscoveryNodeServer server,
                                                       WeaverServerProperties properties) {
        return new WeaverServerLifecycle(server, properties);
    }
}
