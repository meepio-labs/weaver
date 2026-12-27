package com.meepio.middleware.weaver.common.config;

/**
 * 配置分段对象共用的参数校验工具（包内可见）。
 *
 * <p>集中维护正数校验与统一错误信息格式，避免各个 Config 分段的 Builder 重复实现校验逻辑；
 * 仅做无状态参数校验，不持有任何配置状态。</p>
 *
 * @since 0.1.0
 */
final class ConfigValidation {
    /** 工具类禁止实例化。 */
    private ConfigValidation() {
    }

    /**
     * 校验 long 参数为正数并原样返回。
     *
     * @param value 待校验值
     * @param name  参数名（用于错误消息）
     * @return 原值
     * @throws IllegalArgumentException 参数小于等于 0 时
     */
    static long positive(long value, String name) {
        if (value <= 0L) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /**
     * 校验 int 参数为正数并原样返回。
     *
     * @param value 待校验值
     * @param name  参数名（用于错误消息）
     * @return 原值
     * @throws IllegalArgumentException 参数小于等于 0 时
     */
    static int positive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }
}
