package com.meepio.middleware.weaver.sdk.spring.support;

import org.springframework.core.SpringVersion;

import java.lang.reflect.Method;

/**
 * Weaver Spring 适配层的运行环境兼容性探测与启动期校验。
 *
 * <p><b>为什么需要它：</b>Weaver 一期要求同一套核心制品在 JDK 8 / 11 / 17 / 21 上可用，
 * 并同时支持 Spring Framework 5.3 与 6.x、Spring Boot 2.x 与 3.x。类缺失、版本错配如果只表现为
 * {@code NoClassDefFoundError}，业务很难定位；这里在启动阶段主动校验并给出可操作的错误信息。</p>
 *
 * <p><b>约束（对齐设计基线 §20.5）：</b></p>
 * <ul>
 *   <li>运行环境版本只用于启动校验与日志，<b>禁止用于行为分支</b>；实际行为一律由条件注解与类路径决定；</li>
 *   <li>只通过 public API / 反射探测能力，不依赖 JDK 内部结构；</li>
 *   <li>不使用 JDK 9+ API（保持 Java 8 源级兼容）。</li>
 * </ul>
 */
public final class WeaverCompatibility {
    /** 支持的最低 JDK 主版本。 */
    public static final int MIN_JAVA_MAJOR = 8;
    /** Spring Boot 3 要求的最低 JDK 主版本。 */
    public static final int BOOT3_MIN_JAVA_MAJOR = 17;
    /** 支持的 Spring Framework 主版本。 */
    public static final int SPRING_MAJOR_5 = 5;
    /** 支持的 Spring Framework 主版本。 */
    public static final int SPRING_MAJOR_6 = 6;
    /** 支持的 Spring Boot 主版本。 */
    public static final int BOOT_MAJOR_2 = 2;
    /** 支持的 Spring Boot 主版本。 */
    public static final int BOOT_MAJOR_3 = 3;

    /** 工具类禁止实例化。 */
    private WeaverCompatibility() {
    }

    /**
     * 解析当前 JVM 的主版本号。
     *
     * <p>JDK 8 的 {@code java.specification.version} 为 {@code 1.8}，JDK 9+ 为 {@code 9} / {@code 17} 等；
     * 这里统一转换为 {@code 8} / {@code 9} / {@code 17} 这样的主版本。</p>
     *
     * @return JVM 主版本号；无法解析时返回 -1
     */
    public static int javaMajorVersion() {
        String version = System.getProperty("java.specification.version");
        if (version == null) {
            return -1;
        }
        String trimmed = version.trim();
        if (trimmed.startsWith("1.")) {
            return parseLeadingInt(trimmed.substring(2));
        }
        return parseLeadingInt(trimmed);
    }

    /**
     * 获取 Spring Framework 版本（来自 {@link SpringVersion}）。
     *
     * @return 版本字符串；无法获取时返回 {@code unknown}
     */
    public static String springVersion() {
        String version = SpringVersion.getVersion();
        return version == null || version.trim().isEmpty() ? "unknown" : version.trim();
    }

    /**
     * 获取 Spring Framework 主版本号。
     *
     * @return 主版本号；无法解析时返回 -1
     */
    public static int springMajorVersion() {
        return parseMajorVersion(springVersion());
    }

    /**
     * 通过反射探测 Spring Boot 版本，避免 {@code weaver-sdk-spring} 对 Spring Boot 产生编译期依赖。
     *
     * <p>探测顺序：</p>
     * <ol>
     *   <li>{@code org.springframework.boot.SpringBootVersion.getVersion()}（Boot 2/3 均存在）；</li>
     *   <li>{@code org.springframework.boot.SpringApplication} 所在包的 Implementation-Version（兜底）。</li>
     * </ol>
     *
     * @return Spring Boot 版本字符串；类路径无 Spring Boot 时返回 null
     */
    public static String springBootVersion() {
        try {
            Class<?> versionClass = Class.forName("org.springframework.boot.SpringBootVersion");
            Method getVersion = versionClass.getMethod("getVersion");
            Object value = getVersion.invoke(null);
            if (value instanceof String && !((String) value).trim().isEmpty()) {
                return ((String) value).trim();
            }
        } catch (Exception ignored) {
            // 没有 SpringBootVersion 或反射失败时退回包版本探测，不在此处抛错。
        }
        try {
            Class<?> appClass = Class.forName("org.springframework.boot.SpringApplication");
            Package pkg = appClass.getPackage();
            if (pkg != null && pkg.getImplementationVersion() != null) {
                return pkg.getImplementationVersion().trim();
            }
        } catch (Exception ignored) {
            // 未引入 Spring Boot 时属于正常情况。
        }
        return null;
    }

    /**
     * 校验普通 Spring 接入形态的运行环境：JDK ≥ 8，Spring Framework 主版本为 5 或 6。
     *
     * @throws IllegalStateException 环境不满足要求时，错误信息包含检测到的具体版本
     */
    public static void validateSpringRuntime() {
        int javaMajor = javaMajorVersion();
        if (javaMajor != -1 && javaMajor < MIN_JAVA_MAJOR) {
            throw new IllegalStateException("weaver-sdk-spring requires JDK " + MIN_JAVA_MAJOR
                    + "+, detected JDK " + javaMajor);
        }
        int springMajor = springMajorVersion();
        if (springMajor != SPRING_MAJOR_5 && springMajor != SPRING_MAJOR_6) {
            throw new IllegalStateException("weaver-sdk-spring requires Spring Framework 5.3.x or 6.x, detected "
                    + springVersion() + "; check spring-context version on the classpath");
        }
    }

    /**
     * 校验 Spring Boot starter 与当前 Boot 运行时主版本是否匹配，并在启动阶段 fail-fast。
     *
     * <p>典型错误：Boot 2 应用误引入 Boot 3 starter（或相反），此时会因 Spring 6/Jakarta 类缺失
     * 表现为难以理解的 {@code NoClassDefFoundError}；这里改为明确的启动异常。</p>
     *
     * @param expectedMajor 当前 starter 期望的 Spring Boot 主版本（2 或 3）
     * @throws IllegalStateException 运行时未引入 Spring Boot、主版本不匹配或 JDK 不满足 Boot 3 要求时
     */
    public static void validateSpringBootMajor(int expectedMajor) {
        validateSpringRuntime();
        String bootVersion = springBootVersion();
        if (bootVersion == null || bootVersion.trim().isEmpty()) {
            throw new IllegalStateException("weaver-sdk-spring-boot starter requires Spring Boot "
                    + expectedMajor + ".x, but no Spring Boot runtime was detected on the classpath");
        }
        int actualMajor = parseMajorVersion(bootVersion);
        if (actualMajor != expectedMajor) {
            String expectedArtifact = expectedMajor == BOOT_MAJOR_3
                    ? "weaver-sdk-spring-boot3-starter" : "weaver-sdk-spring-boot-starter";
            String suggestedArtifact = expectedMajor == BOOT_MAJOR_3
                    ? "weaver-sdk-spring-boot-starter" : "weaver-sdk-spring-boot3-starter";
            throw new IllegalStateException("Incompatible Spring Boot version for " + expectedArtifact
                    + ": requires Spring Boot " + expectedMajor + ".x, detected " + bootVersion
                    + "; use " + suggestedArtifact + " instead");
        }
        if (expectedMajor == BOOT_MAJOR_3) {
            int javaMajor = javaMajorVersion();
            if (javaMajor != -1 && javaMajor < BOOT3_MIN_JAVA_MAJOR) {
                throw new IllegalStateException("Spring Boot 3.x requires JDK " + BOOT3_MIN_JAVA_MAJOR
                        + "+, detected JDK " + javaMajor);
            }
        }
    }

    /**
     * 解析版本字符串的主版本号，供校验与测试使用。
     *
     * @param version 版本号，例如 {@code 3.5.16} / {@code 1.8} / {@code 2.7.18-SNAPSHOT}
     * @return 主版本号；无法解析时返回 -1
     */
    public static int parseMajorVersion(String version) {
        if (version == null) {
            return -1;
        }
        String trimmed = version.trim();
        if (trimmed.isEmpty()) {
            return -1;
        }
        if (trimmed.startsWith("1.")) {
            return parseLeadingInt(trimmed.substring(2));
        }
        return parseLeadingInt(trimmed);
    }

    /**
     * 生成用于启动日志的环境描述（仅信息展示，不参与行为判断）。
     *
     * @return 形如 {@code JDK 17, Spring 6.2.19, Spring Boot 3.5.16} 的描述
     */
    public static String describeEnvironment() {
        String boot = springBootVersion();
        return "JDK " + javaMajorVersion() + ", Spring " + springVersion()
                + ", Spring Boot " + (boot == null ? "not-detected" : boot);
    }

    /** 从字符串开头解析连续数字；非数字开头返回 -1。 */
    private static int parseLeadingInt(String value) {
        int end = 0;
        while (end < value.length() && Character.isDigit(value.charAt(end))) {
            end++;
        }
        if (end == 0) {
            return -1;
        }
        try {
            return Integer.parseInt(value.substring(0, end));
        } catch (NumberFormatException ex) {
            return -1;
        }
    }
}
