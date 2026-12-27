package com.meepio.middleware.weaver.server.spring.support;

import java.lang.reflect.Method;

/**
 * Weaver Server Spring 适配层的运行环境兼容性探测与启动期校验。
 *
 * <p>目标与 SDK 兼容性校验一致：在启动阶段主动发现 Boot 主版本/ JDK 版本错配，给出可读异常信息，
 * 而不是让业务在后续运行中遇到难以理解的 {@code NoClassDefFoundError}。</p>
 *
 * <p>限制：只通过 public API/反射探测，不依赖 JDK 内部结构；不使用 JDK 9+ API，保持 Java 8 源级兼容。</p>
 *
 * @since 0.1.0
 */
public final class WeaverServerCompatibility {
    /** 支持的最低 JDK 主版本。 */
    public static final int MIN_JAVA_MAJOR = 8;
    /** Spring Boot 3 要求的最低 JDK 主版本。 */
    public static final int BOOT3_MIN_JAVA_MAJOR = 17;
    /** 支持的 Spring Boot 主版本。 */
    public static final int BOOT_MAJOR_2 = 2;
    /** 支持的 Spring Boot 主版本。 */
    public static final int BOOT_MAJOR_3 = 3;

    /** 工具类禁止实例化。 */
    private WeaverServerCompatibility() {
    }

    /**
     * 解析当前 JVM 主版本号。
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
     * 通过反射探测 Spring Boot 版本，避免共享模块产生 Spring Boot 编译期依赖。
     *
     * @return Boot 版本字符串；类路径无 Spring Boot 时返回 null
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
            // 无 SpringBootVersion 时忽略，下面尝试包版本兜底。
        }
        try {
            Class<?> appClass = Class.forName("org.springframework.boot.SpringApplication");
            Package pkg = appClass.getPackage();
            if (pkg != null && pkg.getImplementationVersion() != null) {
                return pkg.getImplementationVersion().trim();
            }
        } catch (Exception ignored) {
            // 未引入 Spring Boot 属于正常情况。
        }
        return null;
    }

    /**
     * 校验当前 starter 与运行时 Spring Boot 主版本、JDK 主版本是否匹配。
     *
     * @param expectedMajor 期望的 Spring Boot 主版本（2 或 3）
     * @throws IllegalStateException 版本不匹配时
     */
    public static void validateSpringBootMajor(int expectedMajor) {
        int javaMajor = javaMajorVersion();
        if (javaMajor != -1 && javaMajor < MIN_JAVA_MAJOR) {
            throw new IllegalStateException("weaver-server-spring requires JDK " + MIN_JAVA_MAJOR
                    + "+, detected JDK " + javaMajor);
        }
        if (expectedMajor == BOOT_MAJOR_3 && javaMajor != -1 && javaMajor < BOOT3_MIN_JAVA_MAJOR) {
            throw new IllegalStateException("weaver-server-spring-boot3-starter requires JDK "
                    + BOOT3_MIN_JAVA_MAJOR + "+, detected JDK " + javaMajor);
        }
        String version = springBootVersion();
        if (version == null) {
            throw new IllegalStateException("Spring Boot is not available on the classpath; "
                    + "weaver-server-spring-boot starter requires Spring Boot " + expectedMajor + ".x");
        }
        int actualMajor = parseLeadingInt(version);
        if (actualMajor != expectedMajor) {
            String artifact = expectedMajor == BOOT_MAJOR_2
                    ? "weaver-server-spring-boot-starter" : "weaver-server-spring-boot3-starter";
            throw new IllegalStateException("Spring Boot major version mismatch: " + artifact
                    + " requires Boot " + expectedMajor + ".x but detected " + version
                    + "; use the starter matching your Spring Boot version");
        }
    }

    /**
     * 描述当前运行环境，供启动日志输出；不参与任何行为分支。
     *
     * @return 环境描述
     */
    public static String describeEnvironment() {
        return "java=" + javaMajorVersion() + ", springBoot=" + springBootVersion();
    }

    /** 解析字符串前导整数部分；失败返回 -1。 */
    private static int parseLeadingInt(String text) {
        if (text == null) {
            return -1;
        }
        int end = 0;
        while (end < text.length() && Character.isDigit(text.charAt(end))) {
            end++;
        }
        if (end == 0) {
            return -1;
        }
        try {
            return Integer.parseInt(text.substring(0, end));
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
