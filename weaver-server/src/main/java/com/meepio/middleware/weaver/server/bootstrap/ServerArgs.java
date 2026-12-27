package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.cluster.SeedNode;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 服务端启动命令行解析器：把 {@code --key value} 形式的参数解析为 {@link ServerOptions}。
 *
 * <p>支持的参数：</p>
 * <ul>
 *   <li>{@code --node-id <id>}：必填，节点永久身份；</li>
 *   <li>{@code --port <port>}：可选，默认 {@link ServerOptions#DEFAULT_PORT}；</li>
 *   <li>{@code --host <host>}：可选，默认 {@link ServerOptions#DEFAULT_HOST}；</li>
 *   <li>{@code --epoch <long>}：可选，缺省使用调用方传入的 {@code defaultEpoch}；</li>
 *   <li>{@code --advertise-host <host>}：可选，对外通告地址，默认与 {@code --host} 相同；</li>
 *   <li>{@code --up-epoch <long>}：可选，SWIM 成员代次，缺省与 AP epoch 相同；</li>
 *   <li>{@code --seed <nodeId=host:port>}：可选且可重复，集群种子节点，用于冷启动成员发现。</li>
 *   <li>{@code --cp <true|false>}：可选，默认 false；是否启用 CP 控制面（Raft 强一致元数据）；</li>
 *   <li>{@code --cp-data-dir <path>}：启用 CP 时必填，CP Raft 数据根目录；</li>
 *   <li>{@code --cp-group-id <id>}：可选，CP Raft 组标识，默认 {@link ServerOptions#DEFAULT_CP_GROUP_ID}；</li>
 *   <li>{@code --cp-peer-id <host:port>}：启用 CP 时必填，本节点 CP Raft RPC 地址；</li>
 *   <li>{@code --cp-peer <host:port>}：可选且可重复，CP Raft 初始成员地址，缺省为仅本节点单节点组。</li>
 *   <li>{@code --admin-http <true|false>}：可选，默认 false；是否启用管理 HTTP 适配层；</li>
 *   <li>{@code --admin-host <host>}：可选，管理 HTTP 监听地址，默认 {@link ServerOptions#DEFAULT_ADMIN_HOST}（仅本机回环）；</li>
 *   <li>{@code --admin-port <port>}：可选，管理 HTTP 监听端口，默认 {@link ServerOptions#DEFAULT_ADMIN_PORT}；</li>
 *   <li>{@code --admin-token <principalId:role:token>}：可选且可重复，管理面静态 Bearer Token 规格；
 *       未配置时默认拒绝全部需鉴权请求。</li>
 *   <li>{@code --admin-audit-file <path>}：可选，管理面审计 JSON Lines 文件路径；未配置时仅内存审计。</li>
 *   <li>{@code --data-dir <path>}：可选，节点数据目录；配置后在启动阶段通过 {@link NodeEpochStore}
 *       持久化 {@code nodeId/epoch/upEpoch} 水位（重启自动单调递增、显式回退拒绝），生产环境必须配置。</li>
 *   <li>{@code --config <path>}：可选，UTF-8 Properties 配置文件路径；支持服务进程参数与
 *       {@code weaver.registry.<字段名>} 集中配置覆盖，命令行显式参数优先级高于配置文件
 *       （详见 {@link ServerConfigFile}）。</li>
 * </ul>
 *
 * <p>未知参数、缺值或数值非法统一抛 {@link IllegalArgumentException}，由进程入口打印用法并退出，
 * 避免静默忽略配置导致线上启动在错误身份或端口上。</p>
 */
public final class ServerArgs {
    /** 节点身份参数名。 */
    public static final String ARG_NODE_ID = "--node-id";
    /** 监听端口参数名。 */
    public static final String ARG_PORT = "--port";
    /** 监听地址参数名。 */
    public static final String ARG_HOST = "--host";
    /** AP epoch 参数名。 */
    public static final String ARG_EPOCH = "--epoch";
    /** 对外通告地址参数名。 */
    public static final String ARG_ADVERTISE_HOST = "--advertise-host";
    /** SWIM upEpoch 参数名。 */
    public static final String ARG_UP_EPOCH = "--up-epoch";
    /** 集群种子参数名（可重复）。 */
    public static final String ARG_SEED = "--seed";
    /** CP 控制面开关参数名。 */
    public static final String ARG_CP = "--cp";
    /** CP Raft 数据目录参数名。 */
    public static final String ARG_CP_DATA_DIR = "--cp-data-dir";
    /** CP Raft 组标识参数名。 */
    public static final String ARG_CP_GROUP_ID = "--cp-group-id";
    /** CP Raft 本节点 RPC 地址参数名。 */
    public static final String ARG_CP_PEER_ID = "--cp-peer-id";
    /** CP Raft 集群成员参数名（可重复）。 */
    public static final String ARG_CP_PEER = "--cp-peer";
    /** 管理 HTTP 开关参数名。 */
    public static final String ARG_ADMIN_HTTP = "--admin-http";
    /** 管理 HTTP 监听地址参数名。 */
    public static final String ARG_ADMIN_HOST = "--admin-host";
    /** 管理 HTTP 监听端口参数名。 */
    public static final String ARG_ADMIN_PORT = "--admin-port";
    /** 管理面静态 Bearer Token 规格参数名（可重复）。 */
    public static final String ARG_ADMIN_TOKEN = "--admin-token";
    /** 节点数据目录参数名（epoch 水位持久化）。 */
    public static final String ARG_DATA_DIR = "--data-dir";
    /** 管理面审计持久化文件参数名。 */
    public static final String ARG_ADMIN_AUDIT_FILE = "--admin-audit-file";
    /** 配置文件路径参数名。 */
    public static final String ARG_CONFIG = "--config";

    private ServerArgs() {
    }

    /**
     * 解析命令行参数。
     *
     * @param args         进程参数（不能为 null）
     * @param config       全局配置（不能为 null）
     * @param defaultEpoch 未传 {@code --epoch} 时使用的 epoch（建议由注入的 {@code Clock} 生成或读取持久化水位）
     * @return 不可变启动选项
     * @throws IllegalArgumentException 参数非法或未知时
     */
    public static ServerOptions parse(String[] args, RegistryConfig config, long defaultEpoch) {
        if (args == null) {
            throw new IllegalArgumentException("args must not be null");
        }
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        // 第一遍只扫描 --config（同时校验 --key value 成对），用于在解析命令行覆盖项之前加载配置文件默认值。
        String configPath = null;
        for (int i = 0; i < args.length; i++) {
            String key = args[i];
            if (key == null) {
                throw new IllegalArgumentException("argument at index " + i + " must not be null");
            }
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("missing value for argument: " + key);
            }
            String value = args[++i];
            if (ARG_CONFIG.equals(key)) {
                if (value == null || value.trim().isEmpty()) {
                    throw new IllegalArgumentException("config path must not be empty");
                }
                configPath = value.trim();
            }
        }
        ServerConfigFile configFile = configPath == null ? null : ServerConfigFile.load(Paths.get(configPath));

        // 初始值：配置文件优先于默认值，随后命令行逐项覆盖。
        String nodeId = configFile == null ? null : emptyToNull(configFile.getString(ServerConfigFile.KEY_NODE_ID, null));
        String host = configFile == null ? ServerOptions.DEFAULT_HOST
                : configFile.getString(ServerConfigFile.KEY_HOST, ServerOptions.DEFAULT_HOST);
        int port = configFile == null ? ServerOptions.DEFAULT_PORT
                : configFile.getInt(ServerConfigFile.KEY_PORT, ServerOptions.DEFAULT_PORT);
        Long fileEpoch = configFile == null ? null : configFile.getOptionalLong(ServerConfigFile.KEY_EPOCH);
        long epoch = fileEpoch == null ? defaultEpoch : fileEpoch.longValue();
        boolean epochProvided = fileEpoch != null;
        String advertiseHost = configFile == null ? null
                : configFile.getString(ServerConfigFile.KEY_ADVERTISE_HOST, null);
        Long upEpoch = configFile == null ? null : configFile.getOptionalLong(ServerConfigFile.KEY_UP_EPOCH);
        List<SeedNode> seeds = parseSeeds(configFile == null ? Collections.<String>emptyList()
                : configFile.getList(ServerConfigFile.KEY_SEEDS));
        List<SeedNode> cliSeeds = new ArrayList<SeedNode>();
        boolean cpEnabled = configFile != null && configFile.getBoolean(ServerConfigFile.KEY_CP_ENABLED, false);
        String cpDataDir = configFile == null ? null
                : configFile.getString(ServerConfigFile.KEY_CP_DATA_DIR, null);
        String cpGroupId = configFile == null ? ServerOptions.DEFAULT_CP_GROUP_ID
                : configFile.getString(ServerConfigFile.KEY_CP_GROUP_ID, ServerOptions.DEFAULT_CP_GROUP_ID);
        String cpPeerId = configFile == null ? null
                : configFile.getString(ServerConfigFile.KEY_CP_PEER_ID, null);
        List<String> cpPeers = configFile == null ? new ArrayList<String>()
                : new ArrayList<String>(configFile.getList(ServerConfigFile.KEY_CP_PEERS));
        List<String> cliCpPeers = new ArrayList<String>();
        boolean adminEnabled = configFile != null
                && configFile.getBoolean(ServerConfigFile.KEY_ADMIN_ENABLED, ServerOptions.DEFAULT_ADMIN_ENABLED);
        String adminHost = configFile == null ? ServerOptions.DEFAULT_ADMIN_HOST
                : configFile.getString(ServerConfigFile.KEY_ADMIN_HOST, ServerOptions.DEFAULT_ADMIN_HOST);
        int adminPort = configFile == null ? ServerOptions.DEFAULT_ADMIN_PORT
                : configFile.getInt(ServerConfigFile.KEY_ADMIN_PORT, ServerOptions.DEFAULT_ADMIN_PORT);
        List<String> adminTokens = configFile == null ? new ArrayList<String>()
                : new ArrayList<String>(configFile.getList(ServerConfigFile.KEY_ADMIN_TOKENS));
        List<String> cliAdminTokens = new ArrayList<String>();
        String adminAuditLogFile = configFile == null ? null
                : configFile.getString(ServerConfigFile.KEY_ADMIN_AUDIT_FILE, null);
        String dataDir = configFile == null ? null
                : configFile.getString(ServerConfigFile.KEY_DATA_DIR, null);
        // 逐对读取 --key value；遇到无值参数立即失败，避免把下一个参数误当作值吞掉。
        for (int i = 0; i < args.length; i++) {
            String key = args[i];
            if (key == null) {
                throw new IllegalArgumentException("argument at index " + i + " must not be null");
            }
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("missing value for argument: " + key);
            }
            String value = args[++i];
            if (ARG_NODE_ID.equals(key)) {
                nodeId = value;
            } else if (ARG_HOST.equals(key)) {
                host = value;
            } else if (ARG_PORT.equals(key)) {
                port = parseInt(value, ARG_PORT);
            } else if (ARG_EPOCH.equals(key)) {
                epoch = parseLong(value, ARG_EPOCH);
                epochProvided = true;
            } else if (ARG_ADVERTISE_HOST.equals(key)) {
                advertiseHost = value;
            } else if (ARG_UP_EPOCH.equals(key)) {
                upEpoch = Long.valueOf(parseLong(value, ARG_UP_EPOCH));
            } else if (ARG_SEED.equals(key)) {
                cliSeeds.add(SeedNode.parse(value));
            } else if (ARG_CP.equals(key)) {
                cpEnabled = parseBoolean(value, ARG_CP);
            } else if (ARG_CP_DATA_DIR.equals(key)) {
                cpDataDir = value;
            } else if (ARG_CP_GROUP_ID.equals(key)) {
                cpGroupId = value;
            } else if (ARG_CP_PEER_ID.equals(key)) {
                cpPeerId = value;
            } else if (ARG_CP_PEER.equals(key)) {
                cliCpPeers.add(value);
            } else if (ARG_ADMIN_HTTP.equals(key)) {
                adminEnabled = parseBoolean(value, ARG_ADMIN_HTTP);
            } else if (ARG_ADMIN_HOST.equals(key)) {
                adminHost = value;
            } else if (ARG_ADMIN_PORT.equals(key)) {
                adminPort = parseInt(value, ARG_ADMIN_PORT);
            } else if (ARG_ADMIN_TOKEN.equals(key)) {
                cliAdminTokens.add(value);
            } else if (ARG_ADMIN_AUDIT_FILE.equals(key)) {
                adminAuditLogFile = value;
            } else if (ARG_DATA_DIR.equals(key)) {
                dataDir = value;
            } else if (ARG_CONFIG.equals(key)) {
                // 已在第一遍扫描并加载，这里仅消费键值对。
            } else {
                throw new IllegalArgumentException("unknown argument: " + key);
            }
        }
        // 可重复列表参数：命令行一旦提供即整体覆盖配置文件中的同名列表（而非悄悄追加）。
        if (!cliSeeds.isEmpty()) {
            seeds = cliSeeds;
        }
        if (!cliCpPeers.isEmpty()) {
            cpPeers = cliCpPeers;
        }
        if (!cliAdminTokens.isEmpty()) {
            adminTokens = cliAdminTokens;
        }
        if (nodeId == null) {
            throw new IllegalArgumentException("missing required argument: " + ARG_NODE_ID);
        }
        // 配置文件中的 weaver.registry.* 覆盖集中配置（在 Builder 上做统一校验）。
        RegistryConfig effectiveConfig = configFile == null ? config : configFile.applyRegistryConfig(config);
        ServerOptions.Builder builder = ServerOptions.builder()
                .nodeId(nodeId)
                .host(host)
                .port(port)
                .seeds(seeds)
                .cpEnabled(cpEnabled)
                .cpGroupId(cpGroupId)
                .cpPeers(cpPeers)
                .adminEnabled(adminEnabled)
                .adminHost(adminHost)
                .adminPort(adminPort)
                .adminTokens(adminTokens)
                .adminAuditLogFile(adminAuditLogFile)
                .config(effectiveConfig);
        if (epochProvided) {
            builder.epoch(epoch);
        } else {
            builder.defaultEpoch(epoch);
        }
        if (cpDataDir != null) {
            builder.cpDataDir(cpDataDir);
        }
        if (cpPeerId != null) {
            builder.cpPeerId(cpPeerId);
        }
        if (advertiseHost != null) {
            builder.advertiseHost(advertiseHost);
        }
        if (upEpoch != null) {
            builder.upEpoch(upEpoch.longValue());
        }
        if (dataDir != null) {
            builder.dataDir(dataDir);
        }
        return builder.build();
    }

    /** 解析整数参数，失败时给出带参数名的明确错误。 */
    private static int parseInt(String value, String name) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid integer for " + name + ": " + value, e);
        }
    }

    /** 解析长整数参数，失败时给出带参数名的明确错误。 */
    private static long parseLong(String value, String name) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid long for " + name + ": " + value, e);
        }
    }

    /** 解析布尔参数，只接受 true/false（忽略大小写），避免静默把非法值当 false。 */
    private static boolean parseBoolean(String value, String name) {
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new IllegalArgumentException("invalid boolean for " + name + ": " + value);
    }

    /** 把配置文件中逗号分隔的 seed 字符串解析为 {@link SeedNode} 列表。 */
    private static List<SeedNode> parseSeeds(List<String> rawSeeds) {
        List<SeedNode> parsed = new ArrayList<SeedNode>();
        if (rawSeeds != null) {
            for (String raw : rawSeeds) {
                parsed.add(SeedNode.parse(raw));
            }
        }
        return parsed;
    }

    /** 空串/空白归一为 null，便于区分「配置未提供」与「配置了空值」。 */
    private static String emptyToNull(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value;
    }
}
