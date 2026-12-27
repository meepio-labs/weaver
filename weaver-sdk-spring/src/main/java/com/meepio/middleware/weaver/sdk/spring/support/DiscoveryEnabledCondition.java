package com.meepio.middleware.weaver.sdk.spring.support;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * 普通 Spring（非 Boot）场景下的 {@code discovery.enabled} 开关条件。
 *
 * <p>只使用 Spring Framework 5.3 与 6.x 共有的稳定 API（{@link Condition} /
 * {@link ConditionContext} / {@link AnnotatedTypeMetadata}），保证同一份字节码可在 Spring 6 运行时使用。</p>
 *
 * <p>语义与 Spring Boot 侧的 {@code @ConditionalOnProperty(prefix="discovery", name="enabled",
 * matchIfMissing=true)} 对齐：未配置或值为 {@code true} 时装配；显式 {@code false} 时整体退出装配。</p>
 */
public class DiscoveryEnabledCondition implements Condition {
    /** 配置文件中的开关键名。 */
    public static final String ENABLED_PROPERTY = "discovery.enabled";

    /**
     * 判断当前环境是否启用 Weaver Spring 装配。
     *
     * @param context 条件上下文（提供 Environment）
     * @param metadata 被标注配置类的元数据（本条件不读取）
     * @return true 表示装配；仅当 {@code discovery.enabled} 显式为 false 时返回 false
     */
    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        if (context.getEnvironment() == null) {
            return true;
        }
        String value = context.getEnvironment().getProperty(ENABLED_PROPERTY);
        if (value == null) {
            return true;
        }
        return Boolean.parseBoolean(value.trim());
    }
}
