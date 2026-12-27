package com.meepio.middleware.weaver.server.spring.boot.autoconfigure;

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
 * Spring Boot 2.x 服务端自动装配：读取 {@code weaver.server.*} 配置，创建 {@link DiscoveryNodeServer} 并绑定生命周期。
 *
 * <p>核心行为：</p>
 * <ul>
 *   <li>{@code weaver.server.enabled=false} 时整个自动装配退出（不创建任何 Bean）；</li>
 *   <li>{@link RegistryConfig} 可通过业务自定义 Bean 覆盖，未提供时使用 {@code RegistryConfig.defaults()}；</li>
 *   <li>{@link DiscoveryNodeServer} 与 {@link WeaverServerLifecycle} 均支持 {@code @ConditionalOnMissingBean} 覆盖；</li>
 *   <li>启动前执行 Spring Boot 2 / JDK 8+ 版本校验，避免 starter 误用于 Boot 3 运行时。</li>
 * </ul>
 *
 * <p>同一应用若同时引入 SDK Boot starter，服务端生命周期 phase 低于 SDK 客户端，会先完成端口绑定再启动客户端。</p>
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
        WeaverServerCompatibility.validateSpringBootMajor(WeaverServerCompatibility.BOOT_MAJOR_2);
        LOGGER.info("Weaver Server Spring Boot 2 starter initializing: {}",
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
