package com.meepio.middleware.weaver.server.spring.support;

import com.meepio.middleware.weaver.server.spring.config.WeaverServerProperties;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.List;

/**
 * 普通 Spring（非 Spring Boot）场景下的服务端配置绑定器：把 {@code Environment} 中 {@code weaver.server.*}
 * 属性绑定为 {@link WeaverServerProperties}。
 *
 * <p><b>为什么不用 Spring Boot 的绑定器：</b>{@code weaver-server-spring} 不能依赖 Spring Boot，
 * 而 Spring Framework 自身不提供 {@code @ConfigurationProperties} 风格的宽松绑定。这里实现一个
 * 精简、确定性的绑定器，保证普通 Spring 与 Spring Boot 两种形态使用完全一致的配置键和默认值。</p>
 *
 * <p><b>支持的写法：</b></p>
 * <ul>
 *   <li>标量键：{@code weaver.server.node-id}、{@code weaver.server.host}、{@code weaver.server.port} 等；
 *       同时接受驼峰别名（如 {@code nodeId}），与 Spring Boot 宽松绑定保持兼容；</li>
 *   <li>可选 epoch 水位：{@code weaver.server.epoch}、{@code weaver.server.up-epoch}（未配置时保持 null）；</li>
 *   <li>列表：{@code weaver.server.seeds=node1=host:port,node2=host:port} 或
 *       {@code weaver.server.seeds[0]=...}；{@code cp.peers}、{@code admin.tokens} 写法一致；</li>
 *   <li>嵌套对象：{@code weaver.server.cp.*} 与 {@code weaver.server.admin.*}。</li>
 * </ul>
 *
 * <p>绑定器只做字符串解析与类型转换；语义校验（如必填 node-id、CP 目录）由
 * {@link WeaverServerProperties#toServerOptions} 统一完成，保证普通 Spring、Boot 与原生启动的错误信息一致。</p>
 */
public final class ServerPropertyBinder {
    /** 默认配置前缀，与 Spring Boot {@code @ConfigurationProperties(prefix = "weaver.server")} 保持一致。 */
    public static final String DEFAULT_PREFIX = "weaver.server";

    /** 工具类禁止实例化。 */
    private ServerPropertyBinder() {
    }

    /**
     * 按默认前缀 {@code weaver.server} 绑定配置。
     *
     * @param environment Spring 环境，不能为 null
     * @return 绑定后的配置对象（未做最终语义校验）
     */
    public static WeaverServerProperties bind(Environment environment) {
        return bind(environment, DEFAULT_PREFIX);
    }

    /**
     * 按指定前缀绑定配置。
     *
     * @param environment Spring 环境，不能为 null
     * @param prefix 配置前缀；为空白时回落到 {@code weaver.server}
     * @return 绑定后的配置对象（未做最终语义校验）
     * @throws IllegalArgumentException 属性值格式非法（如非法的布尔/数字）时
     */
    public static WeaverServerProperties bind(Environment environment, String prefix) {
        if (environment == null) {
            throw new IllegalArgumentException("environment must not be null");
        }
        String p = (prefix == null || prefix.trim().isEmpty()) ? DEFAULT_PREFIX : prefix.trim();
        WeaverServerProperties props = new WeaverServerProperties();

        // ---- 顶层开关与生命周期 ----
        // enabled 决定配置类是否装配；普通 Spring 由 ServerEnabledCondition 判断，这里仍回填便于业务读取。
        String enabled = get(environment, p + ".enabled", null);
        if (enabled != null) {
            props.setEnabled(parseBoolean(enabled, p + ".enabled"));
        }
        String autoStartup = get(environment, p + ".auto-startup", p + ".autoStartup");
        if (autoStartup != null) {
            props.setAutoStartup(parseBoolean(autoStartup, p + ".auto-startup"));
        }

        // ---- 节点身份与监听地址 ----
        String nodeId = get(environment, p + ".node-id", p + ".nodeId");
        if (nodeId != null) {
            props.setNodeId(nodeId);
        }
        String host = get(environment, p + ".host", null);
        if (host != null) {
            props.setHost(host);
        }
        String port = get(environment, p + ".port", null);
        if (port != null) {
            props.setPort(parseInt(port, p + ".port"));
        }
        String advertiseHost = get(environment, p + ".advertise-host", p + ".advertiseHost");
        if (advertiseHost != null) {
            props.setAdvertiseHost(advertiseHost);
        }
        String epoch = get(environment, p + ".epoch", null);
        if (epoch != null) {
            props.setEpoch(parseLong(epoch, p + ".epoch"));
        }
        String upEpoch = get(environment, p + ".up-epoch", p + ".upEpoch");
        if (upEpoch != null) {
            props.setUpEpoch(parseLong(upEpoch, p + ".up-epoch"));
        }
        String dataDir = get(environment, p + ".data-dir", p + ".dataDir");
        if (dataDir != null) {
            props.setDataDir(dataDir);
        }

        // ---- 集群种子：支持逗号分隔与索引写法，兼容 Boot 的列表绑定习惯 ----
        props.setSeeds(readList(environment, p + ".seeds", null));

        // ---- CP 控制面嵌套配置 ----
        WeaverServerProperties.Cp cp = props.getCp();
        String cpPrefix = p + ".cp";
        String cpEnabled = get(environment, cpPrefix + ".enabled", null);
        if (cpEnabled != null) {
            cp.setEnabled(parseBoolean(cpEnabled, cpPrefix + ".enabled"));
        }
        String cpDataDir = get(environment, cpPrefix + ".data-dir", cpPrefix + ".dataDir");
        if (cpDataDir != null) {
            cp.setDataDir(cpDataDir);
        }
        String cpGroupId = get(environment, cpPrefix + ".group-id", cpPrefix + ".groupId");
        if (cpGroupId != null) {
            cp.setGroupId(cpGroupId);
        }
        String cpPeerId = get(environment, cpPrefix + ".peer-id", cpPrefix + ".peerId");
        if (cpPeerId != null) {
            cp.setPeerId(cpPeerId);
        }
        cp.setPeers(readList(environment, cpPrefix + ".peers", null));

        // ---- 管理 HTTP 嵌套配置 ----
        WeaverServerProperties.Admin admin = props.getAdmin();
        String adminPrefix = p + ".admin";
        String adminEnabled = get(environment, adminPrefix + ".enabled", null);
        if (adminEnabled != null) {
            admin.setEnabled(parseBoolean(adminEnabled, adminPrefix + ".enabled"));
        }
        String adminHost = get(environment, adminPrefix + ".host", null);
        if (adminHost != null) {
            admin.setHost(adminHost);
        }
        String adminPort = get(environment, adminPrefix + ".port", null);
        if (adminPort != null) {
            admin.setPort(parseInt(adminPort, adminPrefix + ".port"));
        }
        admin.setTokens(readList(environment, adminPrefix + ".tokens", null));
        String auditFile = get(environment, adminPrefix + ".audit-file", adminPrefix + ".auditFile");
        if (auditFile != null) {
            admin.setAuditFile(auditFile);
        }
        return props;
    }

    /**
     * 读取属性；优先使用 kebab-case 键名，未命中时回退驼峰别名。
     *
     * @param environment Spring 环境
     * @param key kebab-case 键名
     * @param camelAlias 驼峰别名，可为 null
     * @return 属性原始值；均不存在时返回 null
     */
    private static String get(Environment environment, String key, String camelAlias) {
        String value = environment.getProperty(key);
        if (value == null && camelAlias != null && !camelAlias.equals(key)) {
            value = environment.getProperty(camelAlias);
        }
        return value;
    }

    /**
     * 读取列表属性：支持逗号分隔单键与索引键（{@code key[0]}、{@code key[1]}...）。
     *
     * <p>逗号分隔写法优先；若单键不存在，则从索引 0 递增读取直到缺失。每项均裁剪空白并过滤空项，
     * 返回可变列表供配置对象 setter 正常持有。</p>
     *
     * @param environment Spring 环境
     * @param key 列表键名
     * @param camelAlias 驼峰别名，可为 null
     * @return 解析后的列表；未配置时返回空列表
     */
    private static List<String> readList(Environment environment, String key, String camelAlias) {
        List<String> result = new ArrayList<String>();
        String raw = get(environment, key, camelAlias);
        if (raw != null) {
            // 逗号分隔写法：逐项裁剪并跳过空串，避免尾随逗号产生空元素。
            for (String item : raw.split(",", -1)) {
                String trimmed = item == null ? "" : item.trim();
                if (!trimmed.isEmpty()) {
                    result.add(trimmed);
                }
            }
            return result;
        }
        // 索引写法：遇缺失索引即结束，语义与 Spring 索引绑定一致。
        for (int i = 0; ; i++) {
            String indexed = environment.getProperty(key + "[" + i + "]");
            if (indexed == null) {
                break;
            }
            String trimmed = indexed.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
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
}
