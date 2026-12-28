package com.meepio.middleware.weaver.sdk.spring.support;

import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import com.meepio.middleware.weaver.sdk.spring.config.RegistrationProperties;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 普通 Spring（非 Spring Boot）场景下的配置绑定器：把 {@code Environment} 中 {@code discovery.*} 属性
 * 绑定为 {@link DiscoveryProperties}。
 *
 * <p><b>为什么不用 Spring Boot 的绑定器：</b>{@code weaver-sdk-spring} 不能依赖 Spring Boot，
 * 而 Spring Framework 自身不提供 {@code @ConfigurationProperties} 风格的宽松绑定。这里实现一个
 * 精简、确定性的绑定器，保证普通 Spring 与 Spring Boot 两种形态使用完全一致的配置键和默认值。</p>
 *
 * <p><b>支持的写法：</b></p>
 * <ul>
 *   <li>标量键：{@code discovery.enabled}、{@code discovery.client-id}、{@code discovery.rpc-timeout} 等；</li>
 *   <li>时长：支持数字（毫秒）、带单位后缀（{@code ms}/{@code s}/{@code m}/{@code h}/{@code d}）
 *       以及 ISO-8601（{@code PT5S}），例如 {@code discovery.rpc-timeout=5s}；</li>
 *   <li>地址：{@code discovery.endpoints=host1:9090,host2:9090} 或 {@code discovery.endpoints[0]=...}；</li>
 *   <li>实例列表：{@code discovery.instances[0].service-name=...} 等标量字段，以及
 *       {@code discovery.instances[0].metadata.<key>=<value>} 元数据键。</li>
 * </ul>
 *
 * <p>绑定器只做字符串解析与类型转换；语义校验（如必须至少有一个 endpoint）由
 * {@link DiscoveryProperties#toSdkOptions()} 统一完成，保证错误信息一致。</p>
 */
public final class DiscoveryPropertyBinder {
    /** 默认配置前缀，与设计基线 §10.5 一致。 */
    public static final String DEFAULT_PREFIX = "discovery";

    /** 工具类禁止实例化。 */
    private DiscoveryPropertyBinder() {
    }

    /**
     * 按默认前缀 {@code discovery} 绑定配置。
     *
     * @param environment Spring 环境，不能为 null
     * @return 绑定后的配置对象（未做最终语义校验）
     */
    public static DiscoveryProperties bind(Environment environment) {
        return bind(environment, DEFAULT_PREFIX);
    }

    /**
     * 按指定前缀绑定配置。
     *
     * @param environment Spring 环境，不能为 null
     * @param prefix 配置前缀；为空白时回落到 {@code discovery}
     * @return 绑定后的配置对象（未做最终语义校验）
     * @throws IllegalArgumentException 属性值格式非法（如非法的时长/布尔/数字）时
     */
    public static DiscoveryProperties bind(Environment environment, String prefix) {
        if (environment == null) {
            throw new IllegalArgumentException("environment must not be null");
        }
        String p = (prefix == null || prefix.trim().isEmpty()) ? DEFAULT_PREFIX : prefix.trim();
        DiscoveryProperties props = new DiscoveryProperties();

        String enabled = get(environment, p + ".enabled", p + ".enabled");
        if (enabled != null) {
            props.setEnabled(parseBoolean(enabled, p + ".enabled"));
        }
        String autoStartup = get(environment, p + ".auto-startup", p + ".autoStartup");
        if (autoStartup != null) {
            props.setAutoStartup(parseBoolean(autoStartup, p + ".auto-startup"));
        }
        bindEndpoints(environment, p, props);

        String clientId = get(environment, p + ".client-id", p + ".clientId");
        if (clientId != null) {
            props.setClientId(clientId);
        }
        String protocolVersion = get(environment, p + ".protocol-version", p + ".protocolVersion");
        if (protocolVersion != null) {
            props.setProtocolVersion(parseInt(protocolVersion, p + ".protocol-version"));
        }
        String reconnectInitial = get(environment, p + ".reconnect-initial-delay", p + ".reconnectInitialDelay");
        if (reconnectInitial != null) {
            props.setReconnectInitialDelay(parseDuration(reconnectInitial, p + ".reconnect-initial-delay"));
        }
        String reconnectMax = get(environment, p + ".reconnect-max-delay", p + ".reconnectMaxDelay");
        if (reconnectMax != null) {
            props.setReconnectMaxDelay(parseDuration(reconnectMax, p + ".reconnect-max-delay"));
        }
        String rpcTimeout = get(environment, p + ".rpc-timeout", p + ".rpcTimeout");
        if (rpcTimeout != null) {
            props.setRpcTimeout(parseDuration(rpcTimeout, p + ".rpc-timeout"));
        }
        String retryInitial = get(environment, p + ".retry-initial-delay", p + ".retryInitialDelay");
        if (retryInitial != null) {
            props.setRetryInitialDelay(parseDuration(retryInitial, p + ".retry-initial-delay"));
        }
        String retryMax = get(environment, p + ".retry-max-delay", p + ".retryMaxDelay");
        if (retryMax != null) {
            props.setRetryMaxDelay(parseDuration(retryMax, p + ".retry-max-delay"));
        }
        String maxSnapshotChunks = get(environment, p + ".max-snapshot-chunks", p + ".maxSnapshotChunks");
        if (maxSnapshotChunks != null) {
            props.setMaxSnapshotChunks(parseInt(maxSnapshotChunks, p + ".max-snapshot-chunks"));
        }
        String localSnapshotDir = get(environment, p + ".local-snapshot-dir", p + ".localSnapshotDir");
        if (localSnapshotDir != null) {
            props.setLocalSnapshotDir(localSnapshotDir);
        }
        String maxCacheBytes = get(environment, p + ".max-cache-bytes", p + ".maxCacheBytes");
        if (maxCacheBytes != null) {
            props.setMaxCacheBytes(parseLong(maxCacheBytes, p + ".max-cache-bytes"));
        }
        String maxServices = get(environment, p + ".max-services", p + ".maxServices");
        if (maxServices != null) {
            props.setMaxServices(parseInt(maxServices, p + ".max-services"));
        }
        String cacheTtl = get(environment, p + ".cache-ttl", p + ".cacheTtl");
        if (cacheTtl != null) {
            props.setCacheTtl(parseDuration(cacheTtl, p + ".cache-ttl"));
        }
        String allowStale = get(environment, p + ".allow-stale-on-startup", p + ".allowStaleOnStartup");
        if (allowStale != null) {
            props.setAllowStaleOnStartup(parseBoolean(allowStale, p + ".allow-stale-on-startup"));
        }
        String autoRegister = get(environment, p + ".auto-register", p + ".autoRegister");
        if (autoRegister != null) {
            props.setAutoRegister(parseBoolean(autoRegister, p + ".auto-register"));
        }
        props.setInstances(bindInstances(environment, p));
        return props;
    }

    /**
     * 解析接入节点地址：优先支持逗号分隔列表，若未配置则回退到 {@code endpoints[i]} 索引写法。
     *
     * <p>逗号分隔时保留空项，交由 {@link DiscoveryProperties#toSdkOptions()} 统一报错，
     * 避免这里静默吞掉错误配置。</p>
     */
    private static void bindEndpoints(Environment environment, String prefix, DiscoveryProperties props) {
        String raw = environment.getProperty(prefix + ".endpoints");
        List<String> endpoints = new ArrayList<String>();
        if (raw != null) {
            for (String item : raw.split(",", -1)) {
                endpoints.add(item.trim());
            }
        } else {
            for (int i = 0; ; i++) {
                String indexed = environment.getProperty(prefix + ".endpoints[" + i + "]");
                if (indexed == null) {
                    break;
                }
                endpoints.add(indexed.trim());
            }
        }
        props.setEndpoints(endpoints);
    }

    /**
     * 解析自动注册实例列表：索引从 0 递增，遇到缺失的 {@code service-name} 即为结束。
     *
     * <p>元数据通过枚举可枚举 PropertySource 收集 {@code instances[i].metadata.<key>}，
     * 同名键以高优先级 PropertySource 为准。</p>
     */
    private static List<RegistrationProperties> bindInstances(Environment environment, String prefix) {
        List<RegistrationProperties> instances = new ArrayList<RegistrationProperties>();
        for (int i = 0; ; i++) {
            String base = prefix + ".instances[" + i + "]";
            String serviceName = get(environment, base + ".service-name", base + ".serviceName");
            if (serviceName == null) {
                break;
            }
            RegistrationProperties reg = new RegistrationProperties();
            reg.setServiceName(serviceName);
            reg.setNamespace(valueOrNull(environment, base + ".namespace", base + ".namespace", reg.getNamespace()));
            reg.setGroup(valueOrNull(environment, base + ".group", base + ".group", reg.getGroup()));
            reg.setCluster(valueOrNull(environment, base + ".cluster", base + ".cluster", reg.getCluster()));
            reg.setHost(valueOrNull(environment, base + ".host", base + ".host", reg.getHost()));
            String port = get(environment, base + ".port", base + ".port");
            if (port != null) {
                reg.setPort(parseInt(port, base + ".port"));
            }
            reg.setProtocol(valueOrNull(environment, base + ".protocol", base + ".protocol", reg.getProtocol()));
            reg.setZone(valueOrNull(environment, base + ".zone", base + ".zone", reg.getZone()));
            reg.setRegion(valueOrNull(environment, base + ".region", base + ".region", reg.getRegion()));
            reg.setVersion(valueOrNull(environment, base + ".version", base + ".version", reg.getVersion()));
            Map<String, String> metadata = new LinkedHashMap<String, String>();
            collectPrefixedProperties(environment, base + ".metadata.", metadata);
            reg.setMetadata(metadata);
            instances.add(reg);
        }
        return instances;
    }

    /** 读取属性；不存在时返回 null。 */
    private static String get(Environment environment, String key, String camelAlias) {
        String value = environment.getProperty(key);
        if (value == null && camelAlias != null && !camelAlias.equals(key)) {
            value = environment.getProperty(camelAlias);
        }
        return value;
    }

    /** 读取可选字符串属性：未配置时返回默认值。 */
    private static String valueOrNull(Environment environment, String key, String alias, String defaultValue) {
        String value = get(environment, key, alias);
        return value == null ? defaultValue : value;
    }

    /**
     * 枚举 PropertySource 收集指定前缀下的全部属性。
     *
     * <p>同名键只取第一次出现（遵循 Spring PropertySource 优先级顺序），
     * 仅对可枚举 PropertySource 生效（Map/系统属性/YAML 展开后均支持）。</p>
     */
    private static void collectPrefixedProperties(Environment environment, String prefix, Map<String, String> target) {
        if (!(environment instanceof ConfigurableEnvironment)) {
            return;
        }
        ConfigurableEnvironment configurable = (ConfigurableEnvironment) environment;
        for (PropertySource<?> propertySource : configurable.getPropertySources()) {
            if (!(propertySource instanceof EnumerablePropertySource)) {
                continue;
            }
            EnumerablePropertySource<?> enumerable = (EnumerablePropertySource<?>) propertySource;
            for (String name : enumerable.getPropertyNames()) {
                if (!name.startsWith(prefix)) {
                    continue;
                }
                String key = name.substring(prefix.length());
                if (key.isEmpty() || target.containsKey(key)) {
                    continue;
                }
                String value = environment.getProperty(name);
                if (value != null) {
                    target.put(key, value);
                }
            }
        }
    }

    /** 解析布尔值，仅接受 true/false（大小写不敏感），避免拼写错误被静默当成 false。 */
    private static boolean parseBoolean(String raw, String key) {
        String trimmed = raw.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return true;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return false;
        }
        throw new IllegalArgumentException("invalid boolean for " + key + ": " + raw);
    }

    /** 解析整数属性，失败时补充配置键名。 */
    private static int parseInt(String raw, String key) {
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("invalid integer for " + key + ": " + raw, ex);
        }
    }

    /** 解析长整数属性，失败时补充配置键名。 */
    private static long parseLong(String raw, String key) {
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("invalid long for " + key + ": " + raw, ex);
        }
    }

    /**
     * 解析时长：支持纯数字（毫秒）、单位后缀（ms/s/m/h/d）与 ISO-8601（PT5S）。
     *
     * @throws IllegalArgumentException 格式非法或数值非正时
     */
    static Duration parseDuration(String raw, String key) {
        if (raw == null) {
            throw new IllegalArgumentException("invalid duration for " + key + ": null");
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("invalid duration for " + key + ": blank");
        }
        try {
            if (trimmed.startsWith("P") || trimmed.startsWith("p")) {
                Duration parsed = Duration.parse(trimmed.toUpperCase(Locale.ROOT));
                if (parsed.isZero() || parsed.isNegative()) {
                    throw new IllegalArgumentException("invalid duration for " + key + ": " + raw);
                }
                return parsed;
            }
            long multiplier;
            String numberPart;
            String lower = trimmed.toLowerCase(Locale.ROOT);
            if (lower.endsWith("ms")) {
                multiplier = 1L;
                numberPart = trimmed.substring(0, trimmed.length() - 2);
            } else if (lower.endsWith("s")) {
                multiplier = 1_000L;
                numberPart = trimmed.substring(0, trimmed.length() - 1);
            } else if (lower.endsWith("m")) {
                multiplier = 60_000L;
                numberPart = trimmed.substring(0, trimmed.length() - 1);
            } else if (lower.endsWith("h")) {
                multiplier = 3_600_000L;
                numberPart = trimmed.substring(0, trimmed.length() - 1);
            } else if (lower.endsWith("d")) {
                multiplier = 86_400_000L;
                numberPart = trimmed.substring(0, trimmed.length() - 1);
            } else {
                multiplier = 1L;
                numberPart = trimmed;
            }
            long value = Long.parseLong(numberPart.trim());
            if (value <= 0L) {
                throw new IllegalArgumentException("invalid duration for " + key + ": " + raw);
            }
            return Duration.ofMillis(Math.multiplyExact(value, multiplier));
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("invalid duration for " + key + ": " + raw, ex);
        }
    }
}
