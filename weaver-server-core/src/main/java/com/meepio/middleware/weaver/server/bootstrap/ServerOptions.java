package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.cluster.SeedNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Discovery Node 进程启动选项：节点身份、AP epoch、gRPC 监听地址与全局配置。
 *
 * <p>不可变值对象，构造后可在多线程共享。默认值只覆盖「本地能启动」的最小集合，
 * 生产部署应显式传入 {@code nodeId}、{@code epoch} 与监听选项。</p>
 *
 * <p>设计约束：</p>
 * <ul>
 *   <li>{@code nodeId} 是节点永久身份；一旦 dataDir 丢失导致 epoch 无法单调递增，运维必须换新
 *       {@code nodeId} 重新加入集群，禁止回退 epoch（详见设计基线 epoch 不可回退）；</li>
 *   <li>{@code epoch} 必须非负，实际滚动重启时必须严格大于该节点历史 epoch；</li>
 *   <li>{@code port = 0} 仅用于测试或由内核分配临时端口，启动后通过
 *       {@code DiscoveryNodeServer.port()} 读取实际端口。</li>
 *   <li>{@code seeds} 为空时以单节点模式运行，不启动集群成员与同步调度；非空时启动
 *       SWIM 成员探测、AP 变更同步与摘要修复，种子仅用于冷启动发现。</li>
 *   <li>管理 HTTP 默认关闭；通过 {@code adminEnabled=true} 显式开启后，独立监听
 *       {@code adminHost:adminPort}（默认仅本机回环 127.0.0.1:9091），鉴权凭据由
 *       {@code adminTokens} 提供（为空时默认拒绝全部请求）。</li>
 *   <li>配置 {@code dataDir} 后，启动阶段通过 {@link NodeEpochStore} 在数据目录持久化
 *       {@code nodeId/epoch/upEpoch} 水位：重启自动单调递增、显式回退拒绝、数据目录与节点身份绑定；
 *       未配置 {@code dataDir} 时保持无状态启动（仅适合测试/临时节点，生产必须配置）。</li>
 * </ul>
 */
public final class ServerOptions {
    /** 默认监听地址：所有网卡，便于容器内暴露端口。 */
    public static final String DEFAULT_HOST = "0.0.0.0";
    /** 默认 gRPC 监听端口。 */
    public static final int DEFAULT_PORT = 9090;
    /** 默认 CP Raft 组标识。 */
    public static final String DEFAULT_CP_GROUP_ID = "weaver-cp";
    /** 默认管理 HTTP 开关：默认关闭，避免管理面在未配置令牌时意外暴露。 */
    public static final boolean DEFAULT_ADMIN_ENABLED = false;
    /** 默认管理 HTTP 监听地址：仅本机回环（与 {@link AdminServerConfig#DEFAULT_HOST} 一致）。 */
    public static final String DEFAULT_ADMIN_HOST = AdminServerConfig.DEFAULT_HOST;
    /** 默认管理 HTTP 监听端口（与 {@link AdminServerConfig#DEFAULT_PORT} 一致）。 */
    public static final int DEFAULT_ADMIN_PORT = AdminServerConfig.DEFAULT_PORT;

    /** 节点永久身份，参与 HLC tie-break、anchor 与 SWIM 成员标识。 */
    private final String nodeId;
    /** 本节点 AP 变更流 epoch，重启必须单调增大。 */
    private final long epoch;
    /** gRPC 监听地址。 */
    private final String host;
    /** gRPC 监听端口；0 表示由内核分配临时端口。 */
    private final int port;
    /** 对外通告地址（SWIM 成员表与 Gossip 使用），默认与监听地址相同。 */
    private final String advertiseHost;
    /** SWIM 成员代次 upEpoch，默认与 AP epoch 相同，滚动重启时随 epoch 单调递增。 */
    private final long upEpoch;
    /** 集群种子节点列表，不可变；空表示单节点模式。 */
    private final List<SeedNode> seeds;
    /** 全局集中配置（心跳、TTL、宽限期、推送、协议版本等）。 */
    private final RegistryConfig config;
    /** 是否启用 CP 控制面（Raft 强一致元数据 + 合并视图）；默认 false，保持 M1 纯 AP 行为。 */
    private final boolean cpEnabled;
    /** CP Raft 数据根目录；启用 CP 时必填。 */
    private final String cpDataDir;
    /** CP Raft 组标识；默认 {@link #DEFAULT_CP_GROUP_ID}。 */
    private final String cpGroupId;
    /** 本节点 CP Raft RPC 地址（host:port）；启用 CP 时必填，供对等节点 Raft 通信使用。 */
    private final String cpPeerId;
    /** CP Raft 初始成员地址列表（不可变）；为空时退化为仅含本节点的单节点集群。 */
    private final List<String> cpPeers;
    /** 是否启用管理 HTTP 适配层（默认关闭）。 */
    private final boolean adminEnabled;
    /** 管理 HTTP 监听地址。 */
    private final String adminHost;
    /** 管理 HTTP 监听端口（0 表示由内核分配临时端口，仅测试/嵌入式使用）。 */
    private final int adminPort;
    /** 管理面静态 Bearer Token 规格列表（{@code principalId:role:token}），不可变。 */
    private final List<String> adminTokens;
    /** 管理面审计持久化文件路径；null 表示仅内存审计。 */
    private final String adminAuditLogFile;
    /** 节点数据目录（用于持久化 epoch 水位）；null 表示不启用持久化（测试/临时节点）。 */
    private final String dataDir;
    /** AP epoch 是否由调用方显式指定（CLI --epoch 或 Builder.epoch）；自动分配时为 false。 */
    private final boolean epochExplicit;
    /** SWIM upEpoch 是否由调用方显式指定；自动分配时为 false。 */
    private final boolean upEpochExplicit;

    private ServerOptions(Builder builder) {
        this.nodeId = builder.nodeId;
        this.epoch = builder.epoch;
        this.host = builder.host;
        this.port = builder.port;
        this.advertiseHost = builder.advertiseHost == null ? builder.host : builder.advertiseHost;
        this.upEpoch = builder.upEpoch == null ? builder.epoch : builder.upEpoch.longValue();
        this.seeds = Collections.unmodifiableList(new ArrayList<SeedNode>(builder.seeds));
        this.config = builder.config;
        this.cpEnabled = builder.cpEnabled;
        this.cpDataDir = builder.cpDataDir;
        this.cpGroupId = builder.cpGroupId;
        this.cpPeerId = builder.cpPeerId;
        this.cpPeers = Collections.unmodifiableList(new ArrayList<String>(builder.cpPeers));
        this.adminEnabled = builder.adminEnabled;
        this.adminHost = builder.adminHost;
        this.adminPort = builder.adminPort;
        this.adminTokens = Collections.unmodifiableList(new ArrayList<String>(builder.adminTokens));
        this.adminAuditLogFile = builder.adminAuditLogFile;
        this.dataDir = builder.dataDir;
        this.epochExplicit = builder.epochExplicit;
        this.upEpochExplicit = builder.upEpochExplicit;
    }

    /** @return 选项构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 节点永久身份 */
    public String nodeId() {
        return nodeId;
    }

    /** @return AP epoch（非负，重启单调递增） */
    public long epoch() {
        return epoch;
    }

    /** @return gRPC 监听地址 */
    public String host() {
        return host;
    }

    /** @return gRPC 监听端口（0 表示临时端口） */
    public int port() {
        return port;
    }

    /** @return 对外通告地址（SWIM 成员表与 Gossip 使用；默认等于监听地址） */
    public String advertiseHost() {
        return advertiseHost;
    }

    /** @return SWIM 成员代次 upEpoch（默认等于 AP epoch） */
    public long upEpoch() {
        return upEpoch;
    }

    /** @return 集群种子节点（不可修改，空表示单节点模式） */
    public List<SeedNode> seeds() {
        return seeds;
    }

    /** @return 全局集中配置 */
    public RegistryConfig config() {
        return config;
    }

    /** @return 是否启用 CP 控制面 */
    public boolean cpEnabled() {
        return cpEnabled;
    }

    /** @return CP Raft 数据根目录；未启用 CP 时为 null */
    public String cpDataDir() {
        return cpDataDir;
    }

    /** @return CP Raft 组标识 */
    public String cpGroupId() {
        return cpGroupId;
    }

    /** @return 本节点 CP Raft RPC 地址（host:port）；未启用 CP 时为 null */
    public String cpPeerId() {
        return cpPeerId;
    }

    /** @return CP Raft 初始成员地址列表（不可变）；未启用 CP 时为空列表 */
    public List<String> cpPeers() {
        return cpPeers;
    }

    /** @return 是否启用管理 HTTP 适配层 */
    public boolean adminEnabled() {
        return adminEnabled;
    }

    /** @return 管理 HTTP 监听地址 */
    public String adminHost() {
        return adminHost;
    }

    /** @return 管理 HTTP 监听端口（0 表示临时端口） */
    public int adminPort() {
        return adminPort;
    }

    /** @return 管理面静态 Bearer Token 规格列表（不可变，可能为空） */
    public List<String> adminTokens() {
        return adminTokens;
    }

    /** @return 管理面审计持久化文件路径；仅内存审计时为 null */
    public String adminAuditLogFile() {
        return adminAuditLogFile;
    }

    /** @return 节点数据目录；未配置时为 null */
    public String dataDir() {
        return dataDir;
    }

    /** @return AP epoch 是否由调用方显式指定 */
    public boolean epochExplicit() {
        return epochExplicit;
    }

    /** @return SWIM upEpoch 是否由调用方显式指定 */
    public boolean upEpochExplicit() {
        return upEpochExplicit;
    }

    /**
     * 复制当前选项为构造器，供启动阶段做少量字段覆盖（例如 epoch 水位解析后回填）。
     *
     * @return 已复制全部字段的构造器
     */
    public Builder toBuilder() {
        Builder copy = new Builder();
        copy.nodeId = nodeId;
        copy.epoch = epoch;
        copy.epochExplicit = epochExplicit;
        copy.host = host;
        copy.port = port;
        copy.advertiseHost = advertiseHost;
        copy.upEpoch = Long.valueOf(upEpoch);
        copy.upEpochExplicit = upEpochExplicit;
        copy.seeds.addAll(seeds);
        copy.config = config;
        copy.cpEnabled = cpEnabled;
        copy.cpDataDir = cpDataDir;
        copy.cpGroupId = cpGroupId;
        copy.cpPeerId = cpPeerId;
        copy.cpPeers.addAll(cpPeers);
        copy.adminEnabled = adminEnabled;
        copy.adminHost = adminHost;
        copy.adminPort = adminPort;
        copy.adminTokens.addAll(adminTokens);
        copy.adminAuditLogFile = adminAuditLogFile;
        copy.dataDir = dataDir;
        return copy;
    }

    /**
     * 回填 epoch 水位解析结果（仅用于启动引导阶段）。
     *
     * @param resolvedEpoch   解析后的 AP epoch，非负
     * @param resolvedUpEpoch 解析后的 SWIM upEpoch，非负
     * @return 新的不可变选项
     */
    public ServerOptions withEpochResolution(long resolvedEpoch, long resolvedUpEpoch) {
        if (resolvedEpoch < 0L) {
            throw new IllegalArgumentException("resolvedEpoch must be non-negative");
        }
        if (resolvedUpEpoch < 0L) {
            throw new IllegalArgumentException("resolvedUpEpoch must be non-negative");
        }
        Builder copy = toBuilder();
        copy.epoch = resolvedEpoch;
        copy.upEpoch = Long.valueOf(resolvedUpEpoch);
        return new ServerOptions(copy);
    }

    /**
     * {@link ServerOptions} 可变构造器：逐项校验后构建不可变对象。
     * 默认 nodeId、epoch 缺失，调用方必须显式设置。
     */
    public static final class Builder {
        /** 节点永久身份，无默认值。 */
        private String nodeId;
        /** AP epoch，无默认值；调用方需根据持久化水位或启动时间生成。 */
        private long epoch;
        /** 默认监听所有网卡。 */
        private String host = DEFAULT_HOST;
        /** 默认 9090 端口。 */
        private int port = DEFAULT_PORT;
        /** 对外通告地址；null 表示与 host 相同。 */
        private String advertiseHost;
        /** SWIM upEpoch；null 表示与 AP epoch 相同。 */
        private Long upEpoch;
        /** 集群种子节点，默认空（单节点模式）。 */
        private final List<SeedNode> seeds = new ArrayList<SeedNode>();
        /** 默认使用注册中心默认配置。 */
        private RegistryConfig config = RegistryConfig.defaults();
        /** 是否启用 CP 控制面，默认关闭。 */
        private boolean cpEnabled;
        /** CP Raft 数据根目录，启用 CP 时必填。 */
        private String cpDataDir;
        /** CP Raft 组标识，默认 {@link #DEFAULT_CP_GROUP_ID}。 */
        private String cpGroupId = DEFAULT_CP_GROUP_ID;
        /** 本节点 CP Raft RPC 地址（host:port），启用 CP 时必填。 */
        private String cpPeerId;
        /** CP Raft 初始成员列表，默认空（单节点）。 */
        private final List<String> cpPeers = new ArrayList<String>();
        /** 是否启用管理 HTTP 适配层，默认关闭。 */
        private boolean adminEnabled = DEFAULT_ADMIN_ENABLED;
        /** 管理 HTTP 监听地址，默认仅本机回环。 */
        private String adminHost = DEFAULT_ADMIN_HOST;
        /** 管理 HTTP 监听端口，默认 9091。 */
        private int adminPort = DEFAULT_ADMIN_PORT;
        /** 管理面静态 Bearer Token 规格列表。 */
        private final List<String> adminTokens = new ArrayList<String>();
        /** 管理面审计持久化文件路径；null 表示仅内存审计。 */
        private String adminAuditLogFile;
        /** 节点数据目录（epoch 水位持久化）；null 表示不启用。 */
        private String dataDir;
        /** AP epoch 是否由调用方显式指定。 */
        private boolean epochExplicit;
        /** SWIM upEpoch 是否由调用方显式指定。 */
        private boolean upEpochExplicit;

        private Builder() {
        }

        /** 设置节点永久身份，不能为空或空白。 */
        public Builder nodeId(String nodeId) {
            if (nodeId == null || nodeId.trim().isEmpty()) {
                throw new IllegalArgumentException("nodeId must not be empty");
            }
            this.nodeId = nodeId;
            return this;
        }

        /** 设置 AP epoch，不能为负数。 */
        public Builder epoch(long epoch) {
            this.epoch = requireNonNegative(epoch, "epoch");
            this.epochExplicit = true;
            return this;
        }

        /**
         * 设置默认 AP epoch（CLI 未显式传 {@code --epoch} 时使用）：不标记为显式值，
         * 配置了 {@code dataDir} 时由 {@link NodeEpochStore} 在此基础上做单调递增分配。
         */
        public Builder defaultEpoch(long epoch) {
            this.epoch = requireNonNegative(epoch, "epoch");
            this.epochExplicit = false;
            return this;
        }

        /** 校验并返回非负 long。 */
        private static long requireNonNegative(long value, String name) {
            if (value < 0L) {
                throw new IllegalArgumentException(name + " must be non-negative");
            }
            return value;
        }

        /** 设置 gRPC 监听地址，不能为空。 */
        public Builder host(String host) {
            if (host == null || host.trim().isEmpty()) {
                throw new IllegalArgumentException("host must not be empty");
            }
            this.host = host;
            return this;
        }

        /** 设置 gRPC 监听端口，合法范围 0~65535（0 表示由内核分配）。 */
        public Builder port(int port) {
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("port must be between 0 and 65535");
            }
            this.port = port;
            return this;
        }

        /** 设置对外通告地址，不能为空白；集群模式应配置其他节点可达的地址。 */
        public Builder advertiseHost(String advertiseHost) {
            if (advertiseHost == null || advertiseHost.trim().isEmpty()) {
                throw new IllegalArgumentException("advertiseHost must not be empty");
            }
            this.advertiseHost = advertiseHost.trim();
            return this;
        }

        /** 设置 SWIM upEpoch，不能为负数。 */
        public Builder upEpoch(long upEpoch) {
            if (upEpoch < 0L) {
                throw new IllegalArgumentException("upEpoch must be non-negative");
            }
            this.upEpoch = Long.valueOf(upEpoch);
            this.upEpochExplicit = true;
            return this;
        }

        /** 设置节点数据目录（用于持久化 epoch/upEpoch 水位），不能为空白。 */
        public Builder dataDir(String dataDir) {
            if (dataDir == null || dataDir.trim().isEmpty()) {
                throw new IllegalArgumentException("dataDir must not be empty");
            }
            this.dataDir = dataDir.trim();
            return this;
        }

        /** 追加一个集群种子节点，不能为空。 */
        public Builder addSeed(SeedNode seed) {
            this.seeds.add(Objects.requireNonNull(seed, "seed"));
            return this;
        }

        /** 批量追加集群种子节点（允许空列表）。 */
        public Builder seeds(List<SeedNode> seeds) {
            if (seeds != null) {
                for (SeedNode seed : seeds) {
                    addSeed(seed);
                }
            }
            return this;
        }

        /** 设置全局集中配置，不能为空。 */
        public Builder config(RegistryConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        /** 设置是否启用 CP 控制面。 */
        public Builder cpEnabled(boolean cpEnabled) {
            this.cpEnabled = cpEnabled;
            return this;
        }

        /** 设置 CP Raft 数据根目录，启用 CP 时不能为空。 */
        public Builder cpDataDir(String cpDataDir) {
            this.cpDataDir = cpDataDir;
            return this;
        }

        /** 设置 CP Raft 组标识，不能为空白。 */
        public Builder cpGroupId(String cpGroupId) {
            if (cpGroupId == null || cpGroupId.trim().isEmpty()) {
                throw new IllegalArgumentException("cpGroupId must not be empty");
            }
            this.cpGroupId = cpGroupId.trim();
            return this;
        }

        /** 设置本节点 CP Raft RPC 地址（host:port），启用 CP 时不能为空。 */
        public Builder cpPeerId(String cpPeerId) {
            this.cpPeerId = cpPeerId;
            return this;
        }

        /** 追加一个 CP Raft 初始成员地址（host:port），不能为空白。 */
        public Builder addCpPeer(String peer) {
            if (peer == null || peer.trim().isEmpty()) {
                throw new IllegalArgumentException("cpPeer must not be empty");
            }
            this.cpPeers.add(peer.trim());
            return this;
        }

        /** 批量追加 CP Raft 初始成员地址（允许空列表）。 */
        public Builder cpPeers(List<String> peers) {
            if (peers != null) {
                for (String peer : peers) {
                    addCpPeer(peer);
                }
            }
            return this;
        }

        /** 设置是否启用管理 HTTP 适配层（默认 false）。 */
        public Builder adminEnabled(boolean adminEnabled) {
            this.adminEnabled = adminEnabled;
            return this;
        }

        /** 设置管理 HTTP 监听地址，不能为空白。 */
        public Builder adminHost(String adminHost) {
            if (adminHost == null || adminHost.trim().isEmpty()) {
                throw new IllegalArgumentException("adminHost must not be empty");
            }
            this.adminHost = adminHost.trim();
            return this;
        }

        /** 设置管理 HTTP 监听端口，合法范围 0~65535（0 表示由内核分配）。 */
        public Builder adminPort(int adminPort) {
            if (adminPort < 0 || adminPort > 65535) {
                throw new IllegalArgumentException("adminPort must be between 0 and 65535");
            }
            this.adminPort = adminPort;
            return this;
        }

        /** 追加一条管理面静态 Bearer Token 规格（{@code principalId:role:token}），不能为空白。 */
        public Builder addAdminToken(String tokenSpec) {
            if (tokenSpec == null || tokenSpec.trim().isEmpty()) {
                throw new IllegalArgumentException("adminToken must not be empty");
            }
            this.adminTokens.add(tokenSpec.trim());
            return this;
        }

        /** 批量追加管理面静态 Bearer Token 规格（允许空列表）。 */
        public Builder adminTokens(List<String> tokenSpecs) {
            if (tokenSpecs != null) {
                for (String spec : tokenSpecs) {
                    addAdminToken(spec);
                }
            }
            return this;
        }

        /** 设置管理面审计持久化文件路径（JSON Lines 追加），不能为空白。 */
        public Builder adminAuditLogFile(String adminAuditLogFile) {
            if (adminAuditLogFile == null) {
                this.adminAuditLogFile = null;
                return this;
            }
            if (adminAuditLogFile.trim().isEmpty()) {
                throw new IllegalArgumentException("adminAuditLogFile must not be empty");
            }
            this.adminAuditLogFile = adminAuditLogFile.trim();
            return this;
        }

        /**
         * 构建不可变启动选项。
         *
         * @return 启动选项
         * @throws IllegalArgumentException nodeId 未设置时
         */
        public ServerOptions build() {
            if (nodeId == null) {
                throw new IllegalArgumentException("nodeId is required");
            }
            if (cpEnabled) {
                if (cpDataDir == null || cpDataDir.trim().isEmpty()) {
                    throw new IllegalArgumentException("cpDataDir is required when CP is enabled");
                }
                if (cpPeerId == null || cpPeerId.trim().isEmpty()) {
                    throw new IllegalArgumentException("cpPeerId is required when CP is enabled");
                }
                if (cpPeers.isEmpty()) {
                    // 未显式配置集群成员时退化为单节点 Raft 组（本节点为唯一成员）。
                    cpPeers.add(cpPeerId.trim());
                }
            }
            return new ServerOptions(this);
        }
    }
}
