package com.meepio.middleware.weaver.sdk.spring.lifecycle;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.support.DiscoveryPropertyBinder;
import com.meepio.middleware.weaver.sdk.spring.support.WeaverCompatibility;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;

/**
 * 传统 Spring（XML / 注解）接入的 {@link FactoryBean}：负责构造 {@link WeaverClient}。
 *
 * <p><b>使用方式：</b></p>
 * <pre>{@code
 * <bean id="weaverClient" class="...WeaverClientFactoryBean">
 *   <property name="propertyPrefix" value="discovery"/>
 * </bean>
 * <bean id="weaverClientLifecycle" class="...WeaverClientLifecycle">
 *   <constructor-arg ref="weaverClient"/>
 *   <constructor-arg ref="discoveryProperties"/>
 * </bean>
 * }</pre>
 *
 * <p><b>职责边界：</b>FactoryBean 只创建客户端，不主动启动；启动/停止由
 * {@link WeaverClientLifecycle} 绑定容器生命周期。销毁时兜底关闭客户端（{@code close()} 幂等）。</p>
 *
 * <p>配置来源二选一：直接注入 {@link DiscoveryProperties}，或仅指定 {@code propertyPrefix}
 * 由 {@link DiscoveryPropertyBinder} 从 Spring {@link Environment} 绑定。</p>
 */
public class WeaverClientFactoryBean
        implements FactoryBean<WeaverClient>, InitializingBean, DisposableBean, EnvironmentAware {
    /** Spring 环境，用于按前缀绑定配置。 */
    private Environment environment;
    /** 配置前缀，默认 {@code discovery}。 */
    private String propertyPrefix = DiscoveryPropertyBinder.DEFAULT_PREFIX;
    /** 外部直接注入的配置对象；为空时从 Environment 绑定。 */
    private DiscoveryProperties properties;
    /** 可选通道工厂（测试或自定义 TLS/代理时可注入）。 */
    private ChannelFactory channelFactory;
    /** 构造出的客户端实例。 */
    private WeaverClient client;

    /** @param environment Spring 环境（由容器自动注入） */
    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    /** @param propertyPrefix 配置前缀；空白时回落到 discovery */
    public void setPropertyPrefix(String propertyPrefix) {
        if (propertyPrefix != null && !propertyPrefix.trim().isEmpty()) {
            this.propertyPrefix = propertyPrefix.trim();
        }
    }

    /** @param properties 直接指定的配置对象（优先于 Environment 绑定） */
    public void setProperties(DiscoveryProperties properties) {
        this.properties = properties;
    }

    /** @param channelFactory 可选通道工厂 */
    public void setChannelFactory(ChannelFactory channelFactory) {
        this.channelFactory = channelFactory;
    }

    /**
     * 容器初始化回调：解析配置、校验运行环境并构造客户端。
     *
     * <p>这里还会调用 {@link DiscoveryProperties#toAutoRegistrations()} 做自动注册配置的 fail-fast 校验，
     * 即使业务只使用 FactoryBean 而忘记接生命周期，也能在启动阶段暴露错误配置。</p>
     *
     * @throws IllegalStateException 既未注入配置又没有可用 Environment 时
     */
    @Override
    public void afterPropertiesSet() {
        DiscoveryProperties resolved = properties;
        if (resolved == null) {
            if (environment == null) {
                throw new IllegalStateException(
                        "WeaverClientFactoryBean requires either DiscoveryProperties or Spring Environment");
            }
            resolved = DiscoveryPropertyBinder.bind(environment, propertyPrefix);
        }
        WeaverCompatibility.validateSpringRuntime();
        // 提前校验自动注册配置，避免把错误延迟到 start() 才暴露。
        resolved.toAutoRegistrations();
        SdkOptions options = resolved.toSdkOptions();
        this.client = channelFactory == null
                ? new WeaverClient(options)
                : new WeaverClient(options, channelFactory);
    }

    /**
     * @return 构造好的客户端（尚未 start）
     * @throws IllegalStateException 尚未初始化时
     */
    @Override
    public WeaverClient getObject() {
        if (client == null) {
            throw new IllegalStateException("WeaverClientFactoryBean has not been initialized");
        }
        return client;
    }

    /** @return 产物类型 {@link WeaverClient} */
    @Override
    public Class<?> getObjectType() {
        return WeaverClient.class;
    }

    /** @return 单例 bean */
    @Override
    public boolean isSingleton() {
        return true;
    }

    /** 容器销毁回调：兜底关闭客户端；{@code close()} 幂等，可与生命周期 bean 共存。 */
    @Override
    public void destroy() {
        if (client != null) {
            client.close();
        }
    }
}
