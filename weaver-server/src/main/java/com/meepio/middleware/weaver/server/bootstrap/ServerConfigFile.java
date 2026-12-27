package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;

import java.io.IOException;
import java.io.Reader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * 服务端 Properties 配置文件加载器：为 {@code --config <path>} 提供可审计、强校验的配置来源。
 *
 * <p>配置键分为两组（统一前缀 {@code weaver.}）：</p>
 * <ul>
 *   <li><b>服务进程参数</b>：{@code weaver.nodeId}、{@code weaver.host}、{@code weaver.port}、
 *       {@code weaver.epoch}、{@code weaver.upEpoch}、{@code weaver.dataDir}、{@code weaver.advertiseHost}、
 *       {@code weaver.seed}（逗号分隔）、{@code weaver.cp.*}、{@code weaver.admin.*}；</li>
 *   <li><b>集中配置覆盖</b>：{@code weaver.registry.<字段名>}，字段名与 {@link RegistryConfig.Builder}
 *       的 setter 名一致（如 {@code weaver.registry.heartbeatIntervalMs=5000}、
 *       {@code weaver.registry.probeEnabled=true}）。</li>
 * </ul>
 *
 * <p>校验原则（避免拼写错误静默忽略）：</p>
 * <ul>
 *   <li>未知键（既不是服务参数也不是已支持的 {@code weaver.registry.*}）一律在加载阶段失败；</li>
 *   <li>数值/布尔解析失败、类型不支持、Builder 跨字段校验失败均抛出 {@link IllegalArgumentException}；</li>
 *   <li>文件读取失败、文件不存在同样抛出 {@link IllegalArgumentException}，由进程入口打印用法并退出；</li>
 *   <li>命令行参数优先级高于配置文件（由 {@link ServerArgs#parse} 合并）。</li>
 * </ul>
 *
 * <p>线程安全：加载完成后只读，可跨线程共享。</p>
 *
 * @since 0.1.0
 */
public final class ServerConfigFile {
    /** 节点 ID 键。 */
    public static final String KEY_NODE_ID = "weaver.nodeId";
    /** gRPC 监听地址键。 */
    public static final String KEY_HOST = "weaver.host";
    /** gRPC 监听端口键。 */
    public static final String KEY_PORT = "weaver.port";
    /** AP epoch 键（显式值，需严格大于持久化水位）。 */
    public static final String KEY_EPOCH = "weaver.epoch";
    /** SWIM upEpoch 键。 */
    public static final String KEY_UP_EPOCH = "weaver.upEpoch";
    /** 节点数据目录键（epoch 水位持久化）。 */
    public static final String KEY_DATA_DIR = "weaver.dataDir";
    /** 对外通告地址键。 */
    public static final String KEY_ADVERTISE_HOST = "weaver.advertiseHost";
    /** 集群种子节点键（逗号分隔的 {@code nodeId=host:port}）。 */
    public static final String KEY_SEEDS = "weaver.seed";
    /** CP 开关键。 */
    public static final String KEY_CP_ENABLED = "weaver.cp.enabled";
    /** CP 数据目录键。 */
    public static final String KEY_CP_DATA_DIR = "weaver.cp.dataDir";
    /** CP Raft 组 ID 键。 */
    public static final String KEY_CP_GROUP_ID = "weaver.cp.groupId";
    /** CP 本节点 Raft 地址键。 */
    public static final String KEY_CP_PEER_ID = "weaver.cp.peerId";
    /** CP Raft 成员地址键（逗号分隔）。 */
    public static final String KEY_CP_PEERS = "weaver.cp.peers";
    /** 管理 HTTP 开关键。 */
    public static final String KEY_ADMIN_ENABLED = "weaver.admin.enabled";
    /** 管理 HTTP 监听地址键。 */
    public static final String KEY_ADMIN_HOST = "weaver.admin.host";
    /** 管理 HTTP 监听端口键。 */
    public static final String KEY_ADMIN_PORT = "weaver.admin.port";
    /** 管理面静态 Bearer Token 规格键（逗号分隔的 {@code principalId:role:token}）。 */
    public static final String KEY_ADMIN_TOKENS = "weaver.admin.tokens";
    /** 管理面审计持久化文件路径键（JSON Lines 追加；未配置时仅内存审计）。 */
    public static final String KEY_ADMIN_AUDIT_FILE = "weaver.admin.auditFile";
    /** 集中配置覆盖键前缀。 */
    public static final String REGISTRY_PREFIX = "weaver.registry.";

    /** 服务进程参数允许键集合。 */
    private static final Set<String> SERVER_KEYS = Collections.unmodifiableSet(new HashSet<String>(Arrays.asList(
            KEY_NODE_ID, KEY_HOST, KEY_PORT, KEY_EPOCH, KEY_UP_EPOCH, KEY_DATA_DIR, KEY_ADVERTISE_HOST, KEY_SEEDS,
            KEY_CP_ENABLED, KEY_CP_DATA_DIR, KEY_CP_GROUP_ID, KEY_CP_PEER_ID, KEY_CP_PEERS,
            KEY_ADMIN_ENABLED, KEY_ADMIN_HOST, KEY_ADMIN_PORT, KEY_ADMIN_TOKENS, KEY_ADMIN_AUDIT_FILE)));

    /** 配置文件路径（用于错误提示）。 */
    private final Path source;
    /** 已加载的只读属性表（原始字符串值）。 */
    private final Properties properties;

    private ServerConfigFile(Path source, Properties properties) {
        this.source = source;
        this.properties = properties;
    }

    /**
     * 加载并校验配置文件。
     *
     * <p>加载流程：读取 UTF-8 Properties → 逐键校验（服务参数白名单或 {@code weaver.registry.*} 必须能匹配
     * {@link RegistryConfig.Builder} 的 setter）→ 返回只读对象。任何未知键或读取失败立即失败。</p>
     *
     * @param path 配置文件路径，不能为空
     * @return 已校验的配置对象
     * @throws IllegalArgumentException 文件不存在/读取失败/包含未知键时
     */
    public static ServerConfigFile load(Path path) {
        Objects.requireNonNull(path, "path");
        Properties loaded = new Properties();
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            loaded.load(reader);
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to load config file " + path + ": " + e.getMessage(), e);
        }
        for (String key : new TreeSet<String>(loaded.stringPropertyNames())) {
            if (SERVER_KEYS.contains(key)) {
                continue;
            }
            if (key.startsWith(REGISTRY_PREFIX)) {
                String field = key.substring(REGISTRY_PREFIX.length());
                findRegistryBuilderMethod(field, key);
                continue;
            }
            throw new IllegalArgumentException("unknown config key in " + path + ": " + key);
        }
        return new ServerConfigFile(path, loaded);
    }

    /** @return 配置文件路径 */
    public Path source() {
        return source;
    }

    /**
     * 是否存在指定配置键（空白值仍视为存在，由具体 getter 决定默认行为）。
     *
     * @param key 配置键
     * @return 存在返回 true
     */
    public boolean contains(String key) {
        return properties.getProperty(key) != null;
    }

    /**
     * 读取字符串配置；缺失时返回默认值，存在时裁剪首尾空白。
     *
     * @param key          配置键
     * @param defaultValue 默认值
     * @return 配置值
     */
    public String getString(String key, String defaultValue) {
        String raw = properties.getProperty(key);
        return raw == null ? defaultValue : raw.trim();
    }

    /**
     * 读取 int 配置；缺失返回默认值，非法值抛 {@link IllegalArgumentException} 并带键名。
     *
     * @param key          配置键
     * @param defaultValue 默认值
     * @return 整数配置
     */
    public int getInt(String key, int defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null) {
            return defaultValue;
        }
        return parseInt(key, raw.trim());
    }

    /**
     * 读取可选 long 配置；缺失返回 null，非法值抛 {@link IllegalArgumentException}。
     *
     * @param key 配置键
     * @return Long 值或 null
     */
    public Long getOptionalLong(String key) {
        String raw = properties.getProperty(key);
        if (raw == null) {
            return null;
        }
        return Long.valueOf(parseLong(key, raw.trim()));
    }

    /**
     * 读取 boolean 配置；只接受 true/false（忽略大小写），缺失返回默认值。
     *
     * @param key          配置键
     * @param defaultValue 默认值
     * @return 布尔配置
     */
    public boolean getBoolean(String key, boolean defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null) {
            return defaultValue;
        }
        return parseBoolean(key, raw.trim());
    }

    /**
     * 读取逗号分隔列表配置：裁剪每项空白并过滤空项；缺失返回空列表。
     *
     * @param key 配置键
     * @return 不可变列表
     */
    public List<String> getList(String key) {
        String raw = properties.getProperty(key);
        if (raw == null || raw.trim().isEmpty()) {
            return Collections.emptyList();
        }
        String[] parts = raw.split(",");
        List<String> values = new ArrayList<String>(parts.length);
        for (String part : parts) {
            String trimmed = part == null ? "" : part.trim();
            if (!trimmed.isEmpty()) {
                values.add(trimmed);
            }
        }
        return Collections.unmodifiableList(values);
    }

    /**
     * 把配置文件中的 {@code weaver.registry.*} 覆盖项应用到基础集中配置。
     *
     * <p>流程：以 {@link RegistryConfig#toBuilder()} 复制基础配置 → 按字段名反射调用 Builder 对应
     * setter（仅允许 long/int/boolean 参数）→ 由 Builder 完成值域与跨字段校验。</p>
     *
     * @param base 基础配置，不能为空
     * @return 应用覆盖后的不可变配置
     * @throws IllegalArgumentException 值非法或 Builder 校验失败时
     */
    public RegistryConfig applyRegistryConfig(RegistryConfig base) {
        Objects.requireNonNull(base, "base");
        RegistryConfig.Builder builder = base.toBuilder();
        for (String key : new TreeSet<String>(properties.stringPropertyNames())) {
            if (!key.startsWith(REGISTRY_PREFIX)) {
                continue;
            }
            String field = key.substring(REGISTRY_PREFIX.length());
            String raw = properties.getProperty(key);
            String trimmed = raw == null ? "" : raw.trim();
            Method method = findRegistryBuilderMethod(field, key);
            Class<?> parameterType = method.getParameterTypes()[0];
            Object argument;
            if (parameterType == long.class) {
                argument = Long.valueOf(parseLong(key, trimmed));
            } else if (parameterType == int.class) {
                argument = Integer.valueOf(parseInt(key, trimmed));
            } else if (parameterType == boolean.class) {
                argument = Boolean.valueOf(parseBoolean(key, trimmed));
            } else {
                // 当前 RegistryConfig.Builder 全部为 long/int/boolean；出现其它类型说明绑定器未适配，直接报错。
                throw new IllegalArgumentException("unsupported registry config type for " + key);
            }
            try {
                method.invoke(builder, argument);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                throw new IllegalArgumentException("invalid registry config " + key + "=" + trimmed
                        + ": " + cause.getMessage(), cause);
            } catch (IllegalAccessException e) {
                throw new IllegalStateException("failed to access registry config builder for " + key, e);
            }
        }
        try {
            return builder.build();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid registry config in " + source + ": " + e.getMessage(), e);
        }
    }

    /** 查找指定字段名对应的单参数 Builder setter；找不到或参数类型不支持时抛出带键名的错误。 */
    private static Method findRegistryBuilderMethod(String field, String fullKey) {
        if (field.isEmpty()) {
            throw new IllegalArgumentException("invalid registry config key in config file: " + fullKey);
        }
        for (Method method : RegistryConfig.Builder.class.getMethods()) {
            if (!method.getName().equals(field) || method.getParameterTypes().length != 1) {
                continue;
            }
            Class<?> type = method.getParameterTypes()[0];
            if (type == long.class || type == int.class || type == boolean.class) {
                return method;
            }
        }
        throw new IllegalArgumentException("unknown registry config key in config file: " + fullKey);
    }

    /** 解析 int 并给出带键名的错误。 */
    private static int parseInt(String key, String raw) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid integer for config key " + key + ": " + raw, e);
        }
    }

    /** 解析 long 并给出带键名的错误。 */
    private static long parseLong(String key, String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid long for config key " + key + ": " + raw, e);
        }
    }

    /** 解析严格布尔值（true/false，忽略大小写）。 */
    private static boolean parseBoolean(String key, String raw) {
        if ("true".equalsIgnoreCase(raw)) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw)) {
            return false;
        }
        throw new IllegalArgumentException("invalid boolean for config key " + key + ": " + raw);
    }
}
