package com.meepio.middleware.weaver.sdk.spring.support;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WeaverCompatibility} 单元测试：覆盖版本字符串解析、当前测试运行环境
 * （Spring Framework 5.3.x、无 Spring Boot）的探测结果与启动期校验分支。
 */
class WeaverCompatibilityTest {

    @Test
    void parsesMajorVersions() {
        assertThat(WeaverCompatibility.parseMajorVersion("1.8")).isEqualTo(8);
        assertThat(WeaverCompatibility.parseMajorVersion("17")).isEqualTo(17);
        assertThat(WeaverCompatibility.parseMajorVersion("3.5.16")).isEqualTo(3);
        assertThat(WeaverCompatibility.parseMajorVersion("2.7.18-SNAPSHOT")).isEqualTo(2);
        assertThat(WeaverCompatibility.parseMajorVersion(" 6.2.19 ")).isEqualTo(6);
        assertThat(WeaverCompatibility.parseMajorVersion(null)).isEqualTo(-1);
        assertThat(WeaverCompatibility.parseMajorVersion("  ")).isEqualTo(-1);
        assertThat(WeaverCompatibility.parseMajorVersion("snapshot")).isEqualTo(-1);
        assertThat(WeaverCompatibility.parseMajorVersion("1.x")).isEqualTo(-1);
    }

    @Test
    void detectsCurrentSpringEnvironment() {
        assertThat(WeaverCompatibility.javaMajorVersion()).isGreaterThanOrEqualTo(8);
        assertThat(WeaverCompatibility.springVersion()).startsWith("5.3");
        assertThat(WeaverCompatibility.springMajorVersion()).isEqualTo(WeaverCompatibility.SPRING_MAJOR_5);
        assertThat(WeaverCompatibility.describeEnvironment())
                .contains("JDK " + WeaverCompatibility.javaMajorVersion())
                .contains("Spring " + WeaverCompatibility.springVersion())
                .contains("Spring Boot not-detected");
    }

    @Test
    void springRuntimeValidationPassesOnSupportedClasspath() {
        assertThatCode(WeaverCompatibility::validateSpringRuntime).doesNotThrowAnyException();
    }

    @Test
    void bootMajorValidationFailsWhenBootNotOnClasspath() {
        // weaver-sdk-spring 自身不依赖 Spring Boot；独立使用时必须给出明确错误而不是 NPE。
        assertThat(WeaverCompatibility.springBootVersion()).isNull();
        assertThatThrownBy(() -> WeaverCompatibility.validateSpringBootMajor(2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires Spring Boot 2.x")
                .hasMessageContaining("no Spring Boot runtime");
    }
}
