package com.meepio.middleware.weaver.server.spring.config;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.bootstrap.NodeEpochBootstrap;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.server.cluster.SeedNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Spring 服务端配置属性模型（前缀 {@code weaver.server}），供普通 Spring（{@code ServerPropertyBinder}）
 * 与 Spring Boot（{@code @ConfigurationProperties}）共用，负责把外部配置映射为 {@link ServerOptions}。
 *
 * <p>字段与 {@code WeaverServerMain} 命令行参数/common.properties 语义保持一致，支持：</p>
 * <ul>
 *   <li>节点身份与监听：{@code node-id}、{@code host}、{@code port}、{@code advertise-host}；</li>
 *   <li>epoch 水位：{@code epoch} / {@code up-epoch}（可选），{@code data-dir}（配置后启用 {@code epoch.state} 持久化）；</li>
 *   <li>集群种子：{@code seeds}（{@code nodeId=host:port} 列表）；</li>
 *   <li>CP 控制面：{@code cp.enabled} / {@code cp.data-dir} / {@code cp.group-id} / {@code cp.peer-id} / {@code cp.peers}；</li>
 *   <li>管理 HTTP：{@code admin.enabled} / {@code admin.host} / {@code admin.port} / {@code admin.tokens} / {@code admin.audit-file}；</li>
 *   <li>生命周期：{@code auto-startup} 控制是否随 Spring 容器自动启停。</li>
 * </ul>
 *
 * <p>参数校验复用 {@link ServerOptions.Builder} 与 {@link NodeEpochBootstrap}，保证 Spring Boot 启动与命令行启动
 * 具有完全一致的 fail-fast 语义；{@link RegistryConfig} 通过独立 Bean 注入（默认 {@code RegistryConfig.defaults()}）。</p>
 *
 * <p>本类为可变 JavaBean，供 Spring Boot {@code @ConfigurationProperties} 绑定；绑定完成后由生命周期 Bean 只读使用。</p>
 *
 * @since 0.1.0
 */
public class WeaverServerProperties {
    /** 是否启用服务端自动装配（默认 true，与 {@code @ConditionalOnProperty} 匹配）。 */
    private boolean enabled = true;
    /** 是否随 Spring 容器自动启动（false 时需业务手工调用生命周期 Bean）。 */
    private boolean autoStartup = true;
    /** 节点永久身份（必填，非空）。 */
    private String nodeId;
    /** gRPC 监听地址，默认 {@link ServerOptions#DEFAULT_HOST}。 */
    private String host = ServerOptions.DEFAULT_HOST;
    /** gRPC 监听端口，默认 {@link ServerOptions#DEFAULT_PORT}；0 表示临时端口。 */
    private int port = ServerOptions.DEFAULT_PORT;
    /** 对外通告地址（SWIM 成员表使用），为空时等于监听地址。 */
    private String advertiseHost;
    /** 显式 AP epoch（可选；为空时由启动时刻毫秒时间戳/持久化水位决定）。 */
    private Long epoch;
    /** 显式 SWIM upEpoch（可选；为空时默认与 epoch 相同）。 */
    private Long upEpoch;
    /** 节点数据目录（epoch 水位持久化；可选，生产建议配置）。 */
    private String dataDir;
    /** 集群种子列表（{@code nodeId=host:port} 格式；为空表示单节点模式）。 */
    private List<String> seeds = new ArrayList<String>();
    /** CP 控制面配置。 */
    private Cp cp = new Cp();
    /** 管理 HTTP 配置。 */
    private Admin admin = new Admin();

    /** @return 是否启用服务端自动装配 */
    public boolean isEnabled() {
        return enabled;
    }

    /** 设置是否启用服务端自动装配。 */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** @return 是否随容器自动启动 */
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** 设置是否随容器自动启动。 */
    public void setAutoStartup(boolean autoStartup) {
        this.autoStartup = autoStartup;
    }

    /** @return 节点 ID */
    public String getNodeId() {
        return nodeId;
    }

    /** 设置节点 ID（必填）。 */
    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    /** @return gRPC 监听地址 */
    public String getHost() {
        return host;
    }

    /** 设置 gRPC 监听地址。 */
    public void setHost(String host) {
        this.host = host;
    }

    /** @return gRPC 监听端口 */
    public int getPort() {
        return port;
    }

    /** 设置 gRPC 监听端口。 */
    public void setPort(int port) {
        this.port = port;
    }

    /** @return 对外通告地址 */
    public String getAdvertiseHost() {
        return advertiseHost;
    }

    /** 设置对外通告地址。 */
    public void setAdvertiseHost(String advertiseHost) {
        this.advertiseHost = advertiseHost;
    }

    /** @return 显式 AP epoch（可空） */
    public Long getEpoch() {
        return epoch;
    }

    /** 设置显式 AP epoch。 */
    public void setEpoch(Long epoch) {
        this.epoch = epoch;
    }

    /** @return 显式 upEpoch（可空） */
    public Long getUpEpoch() {
        return upEpoch;
    }

    /** 设置显式 upEpoch。 */
    public void setUpEpoch(Long upEpoch) {
        this.upEpoch = upEpoch;
    }

    /** @return 节点数据目录 */
    public String getDataDir() {
        return dataDir;
    }

    /** 设置节点数据目录。 */
    public void setDataDir(String dataDir) {
        this.dataDir = dataDir;
    }

    /** @return 集群种子列表 */
    public List<String> getSeeds() {
        return seeds;
    }

    /** 设置集群种子列表。 */
    public void setSeeds(List<String> seeds) {
        this.seeds = seeds == null ? new ArrayList<String>() : seeds;
    }

    /** @return CP 配置 */
    public Cp getCp() {
        return cp;
    }

    /** 设置 CP 配置。 */
    public void setCp(Cp cp) {
        this.cp = cp == null ? new Cp() : cp;
    }

    /** @return 管理 HTTP 配置 */
    public Admin getAdmin() {
        return admin;
    }

    /** 设置管理 HTTP 配置。 */
    public void setAdmin(Admin admin) {
        this.admin = admin == null ? new Admin() : admin;
    }

    /**
     * 将 Spring 配置转换为 {@link ServerOptions}，并执行 epoch 水位持久化引导（配置 dataDir 时）。
     *
     * <p>流程：校验 nodeId → 逐项填充 Builder（校验失败沿用 ServerOptions 的 IllegalArgumentException）→
     * {@link NodeEpochBootstrap#resolve} 处理 dataDir 下的 epoch 水位。</p>
     *
     * @param baseConfig 基础集中配置（RegistryConfig），不能为空
     * @param clock      注入时钟（自动 epoch 与持久化时间），不能为空
     * @return 最终启动选项
     * @throws IllegalArgumentException 配置缺失或非法时
     * @throws IllegalStateException    epoch 水位持久化失败/回退时
     */
    public ServerOptions toServerOptions(RegistryConfig baseConfig, Clock clock) {
        Objects.requireNonNull(baseConfig, "baseConfig");
        Objects.requireNonNull(clock, "clock");
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("weaver.server.node-id must not be empty");
        }
        ServerOptions.Builder builder = ServerOptions.builder()
                .nodeId(nodeId.trim())
                .host(requireTextOrDefault(host, ServerOptions.DEFAULT_HOST, "weaver.server.host"))
                .port(port)
                .config(baseConfig)
                .cpEnabled(cp.isEnabled())
                .adminEnabled(admin.isEnabled());
        if (advertiseHost != null && !advertiseHost.trim().isEmpty()) {
            builder.advertiseHost(advertiseHost.trim());
        }
        if (epoch != null) {
            builder.epoch(epoch.longValue());
        } else {
            builder.defaultEpoch(clock.currentTimeMillis());
        }
        if (upEpoch != null) {
            builder.upEpoch(upEpoch.longValue());
        }
        if (dataDir != null && !dataDir.trim().isEmpty()) {
            builder.dataDir(dataDir.trim());
        }
        if (seeds != null) {
            for (String raw : seeds) {
                if (raw != null && !raw.trim().isEmpty()) {
                    builder.addSeed(SeedNode.parse(raw.trim()));
                }
            }
        }
        if (cp.isEnabled()) {
            builder.cpDataDir(requireNonEmpty(cp.getDataDir(), "weaver.server.cp.data-dir"));
            builder.cpPeerId(requireNonEmpty(cp.getPeerId(), "weaver.server.cp.peer-id"));
            if (cp.getGroupId() != null && !cp.getGroupId().trim().isEmpty()) {
                builder.cpGroupId(cp.getGroupId().trim());
            }
            if (cp.getPeers() != null) {
                for (String peer : cp.getPeers()) {
                    if (peer != null && !peer.trim().isEmpty()) {
                        builder.addCpPeer(peer.trim());
                    }
                }
            }
        }
        if (admin.getHost() != null && !admin.getHost().trim().isEmpty()) {
            builder.adminHost(admin.getHost().trim());
        }
        builder.adminPort(admin.getPort());
        if (admin.getAuditFile() != null && !admin.getAuditFile().trim().isEmpty()) {
            builder.adminAuditLogFile(admin.getAuditFile().trim());
        }
        if (admin.getTokens() != null) {
            for (String token : admin.getTokens()) {
                if (token != null && !token.trim().isEmpty()) {
                    builder.addAdminToken(token.trim());
                }
            }
        }
        return NodeEpochBootstrap.resolve(builder.build(), clock);
    }

    /** 校验必填文本并返回去空白结果。 */
    private static String requireNonEmpty(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value.trim();
    }

    /** 空值回退默认值并校验非空。 */
    private static String requireTextOrDefault(String value, String defaultValue, String field) {
        if (value == null) {
            return defaultValue;
        }
        return requireNonEmpty(value, field);
    }

    /** CP 控制面配置（嵌套属性）。 */
    public static class Cp {
        /** 是否启用 CP 控制面，默认 false。 */
        private boolean enabled;
        /** CP Raft 数据目录（启用 CP 时必填）。 */
        private String dataDir;
        /** CP Raft 组标识，默认 {@link ServerOptions#DEFAULT_CP_GROUP_ID}。 */
        private String groupId = ServerOptions.DEFAULT_CP_GROUP_ID;
        /** 本节点 CP Raft RPC 地址（启用 CP 时必填）。 */
        private String peerId;
        /** CP Raft 初始成员地址列表。 */
        private List<String> peers = new ArrayList<String>();

        /** @return 是否启用 CP */
        public boolean isEnabled() {
            return enabled;
        }

        /** 设置是否启用 CP。 */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** @return 数据目录 */
        public String getDataDir() {
            return dataDir;
        }

        /** 设置数据目录。 */
        public void setDataDir(String dataDir) {
            this.dataDir = dataDir;
        }

        /** @return 组标识 */
        public String getGroupId() {
            return groupId;
        }

        /** 设置组标识。 */
        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        /** @return 本节点 peerId */
        public String getPeerId() {
            return peerId;
        }

        /** 设置本节点 peerId。 */
        public void setPeerId(String peerId) {
            this.peerId = peerId;
        }

        /** @return 初始成员列表 */
        public List<String> getPeers() {
            return peers;
        }

        /** 设置初始成员列表。 */
        public void setPeers(List<String> peers) {
            this.peers = peers == null ? new ArrayList<String>() : peers;
        }
    }

    /** 管理 HTTP 配置（嵌套属性）。 */
    public static class Admin {
        /** 是否启用管理 HTTP，默认 false。 */
        private boolean enabled;
        /** 监听地址，默认仅本机回环 {@link ServerOptions#DEFAULT_ADMIN_HOST}。 */
        private String host = ServerOptions.DEFAULT_ADMIN_HOST;
        /** 监听端口，默认 {@link ServerOptions#DEFAULT_ADMIN_PORT}。 */
        private int port = ServerOptions.DEFAULT_ADMIN_PORT;
        /** 静态 Bearer Token 规格列表（{@code principalId:role:token}）。 */
        private List<String> tokens = new ArrayList<String>();
        /** 审计 JSON Lines 文件路径（可选）。 */
        private String auditFile;

        /** @return 是否启用管理 HTTP */
        public boolean isEnabled() {
            return enabled;
        }

        /** 设置是否启用管理 HTTP。 */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** @return 监听地址 */
        public String getHost() {
            return host;
        }

        /** 设置监听地址。 */
        public void setHost(String host) {
            this.host = host;
        }

        /** @return 监听端口 */
        public int getPort() {
            return port;
        }

        /** 设置监听端口。 */
        public void setPort(int port) {
            this.port = port;
        }

        /** @return Token 规格列表 */
        public List<String> getTokens() {
            return tokens;
        }

        /** 设置 Token 规格列表。 */
        public void setTokens(List<String> tokens) {
            this.tokens = tokens == null ? new ArrayList<String>() : tokens;
        }

        /** @return 审计文件路径 */
        public String getAuditFile() {
            return auditFile;
        }

        /** 设置审计文件路径。 */
        public void setAuditFile(String auditFile) {
            this.auditFile = auditFile;
        }
    }
}
