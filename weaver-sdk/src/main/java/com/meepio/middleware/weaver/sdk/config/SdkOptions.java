package com.meepio.middleware.weaver.sdk.config;

import com.meepio.middleware.weaver.proto.Capability;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 客户端 SDK 启动选项：接入节点地址、客户端标识、协议版本与重试/重连参数。
 *
 * <p>不可变值对象，构造后可在多线程共享。所有默认值面向“单节点或少量节点联调可直接启动”，
 * 生产部署应显式传入多个接入节点地址（{@code host:port} 或 gRPC target），SDK 在首次连接与
 * 断线重连时轮询 endpoints，实现客户端侧故障切换。</p>
 *
 * <p>关键语义：</p>
 * <ul>
 *   <li>{@code protocolVersion} 随 Hello / Subscribe / Fetch 请求携带，用于滚动升级兼容；</li>
 *   <li>{@code capabilities} 仅声明客户端能力，M1 固定请求纯快照模式（{@code SNAPSHOT_ONLY}）；</li>
 *   <li>重连退避与流/快照重试退避分离：连接建立失败使用 {@code reconnect*DelayMs}，
 *       订阅流重建与 needSnapshot 拉取重试使用 {@code retry*DelayMs}；</li>
 *   <li>所有时间参数均为毫秒且必须为正数，{@code max >= initial}，避免配置错误导致忙循环。</li>
 * </ul>
 */
public final class SdkOptions {
    /** 默认客户端标识。 */
    public static final String DEFAULT_CLIENT_ID = "weaver-sdk";
    /** 默认协议版本，与服务端 RegistryConfig.protocolVersion 默认值一致。 */
    public static final int DEFAULT_PROTOCOL_VERSION = 1;
    /** 默认断线重连初始退避（毫秒）。 */
    public static final long DEFAULT_RECONNECT_INITIAL_DELAY_MS = 500L;
    /** 默认断线重连最大退避（毫秒）。 */
    public static final long DEFAULT_RECONNECT_MAX_DELAY_MS = 5_000L;
    /** 默认单次 RPC / 握手超时（毫秒）。 */
    public static final long DEFAULT_RPC_TIMEOUT_MS = 5_000L;
    /** 默认订阅流重建 / 快照拉取重试初始退避（毫秒）。 */
    public static final long DEFAULT_RETRY_INITIAL_DELAY_MS = 200L;
    /** 默认订阅流重建 / 快照拉取重试最大退避（毫秒）。 */
    public static final long DEFAULT_RETRY_MAX_DELAY_MS = 5_000L;
    /** 单个快照允许的最大分片数，防止异常服务端响应导致内存膨胀。 */
    public static final int DEFAULT_MAX_SNAPSHOT_CHUNKS = 4_096;
    /** 默认磁盘缓存总字节上限（64MB）。 */
    public static final long DEFAULT_MAX_CACHE_BYTES = 64L * 1024L * 1024L;
    /** 默认磁盘缓存服务数上限。 */
    public static final int DEFAULT_MAX_SERVICES = 256;
    /** 默认磁盘缓存 TTL（24 小时，毫秒）。 */
    public static final long DEFAULT_CACHE_TTL_MS = 24L * 60L * 60L * 1000L;

    /** 接入节点地址列表（非空）。 */
    private final List<String> endpoints;
    /** 客户端标识，随 Hello / Subscribe 上报，便于服务端日志与排障。 */
    private final String clientId;
    /** 协议版本。 */
    private final int protocolVersion;
    /** 客户端声明能力列表（只读）。 */
    private final List<Capability> capabilities;
    /** 断线重连初始退避。 */
    private final long reconnectInitialDelayMs;
    /** 断线重连最大退避。 */
    private final long reconnectMaxDelayMs;
    /** 单次 RPC / 握手超时。 */
    private final long rpcTimeoutMs;
    /** 订阅流重建 / 快照拉取重试初始退避。 */
    private final long retryInitialDelayMs;
    /** 订阅流重建 / 快照拉取重试最大退避。 */
    private final long retryMaxDelayMs;
    /** 允许的最大快照分片数。 */
    private final int maxSnapshotChunks;
    /** 本地磁盘快照缓存目录；null 表示关闭磁盘缓存（默认关闭）。 */
    private final String localSnapshotDir;
    /** 磁盘缓存总字节上限。 */
    private final long maxCacheBytes;
    /** 磁盘缓存服务数上限。 */
    private final int maxServices;
    /** 磁盘缓存 TTL（毫秒），超过视为过期并删除。 */
    private final long cacheTtlMs;
    /** 是否允许冷启动时加载并使用陈旧磁盘视图（默认 false，且必须同时配置 localSnapshotDir）。 */
    private final boolean allowStaleOnStartup;

    private SdkOptions(Builder builder) {
        this.endpoints = Collections.unmodifiableList(new ArrayList<String>(builder.endpoints));
        this.clientId = builder.clientId;
        this.protocolVersion = builder.protocolVersion;
        this.capabilities = Collections.unmodifiableList(new ArrayList<Capability>(builder.capabilities));
        this.reconnectInitialDelayMs = builder.reconnectInitialDelayMs;
        this.reconnectMaxDelayMs = builder.reconnectMaxDelayMs;
        this.rpcTimeoutMs = builder.rpcTimeoutMs;
        this.retryInitialDelayMs = builder.retryInitialDelayMs;
        this.retryMaxDelayMs = builder.retryMaxDelayMs;
        this.maxSnapshotChunks = builder.maxSnapshotChunks;
        this.localSnapshotDir = builder.localSnapshotDir;
        this.maxCacheBytes = builder.maxCacheBytes;
        this.maxServices = builder.maxServices;
        this.cacheTtlMs = builder.cacheTtlMs;
        this.allowStaleOnStartup = builder.allowStaleOnStartup;
    }

    /** @return 选项构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 快捷构造单节点选项：默认客户端标识、协议版本与退避参数。
     *
     * @param endpoint 接入节点地址（{@code host:port} 或 gRPC target），不能为空
     * @return 启动选项
     */
    public static SdkOptions forEndpoint(String endpoint) {
        return builder().addEndpoint(endpoint).build();
    }

    /** @return 接入节点地址不可变列表 */
    public List<String> endpoints() {
        return endpoints;
    }

    /** @return 客户端标识 */
    public String clientId() {
        return clientId;
    }

    /** @return 协议版本 */
    public int protocolVersion() {
        return protocolVersion;
    }

    /** @return 客户端能力不可变列表 */
    public List<Capability> capabilities() {
        return capabilities;
    }

    /** @return 断线重连初始退避（毫秒） */
    public long reconnectInitialDelayMs() {
        return reconnectInitialDelayMs;
    }

    /** @return 断线重连最大退避（毫秒） */
    public long reconnectMaxDelayMs() {
        return reconnectMaxDelayMs;
    }

    /** @return 单次 RPC / 握手超时（毫秒） */
    public long rpcTimeoutMs() {
        return rpcTimeoutMs;
    }

    /** @return 订阅流 / 快照重试初始退避（毫秒） */
    public long retryInitialDelayMs() {
        return retryInitialDelayMs;
    }

    /** @return 订阅流 / 快照重试最大退避（毫秒） */
    public long retryMaxDelayMs() {
        return retryMaxDelayMs;
    }

    /** @return 最大快照分片数 */
    public int maxSnapshotChunks() {
        return maxSnapshotChunks;
    }

    /** @return 本地磁盘快照缓存目录；null 表示磁盘缓存关闭 */
    public String localSnapshotDir() {
        return localSnapshotDir;
    }

    /** @return 磁盘缓存总字节上限 */
    public long maxCacheBytes() {
        return maxCacheBytes;
    }

    /** @return 磁盘缓存服务数上限 */
    public int maxServices() {
        return maxServices;
    }

    /** @return 磁盘缓存 TTL（毫秒） */
    public long cacheTtlMs() {
        return cacheTtlMs;
    }

    /**
     * 是否允许冷启动时使用陈旧磁盘视图。
     *
     * <p><b>安全红线：</b>默认 false。开启后控制面不可达时业务可能拿到 {@code stale=true} 的视图，
     * 调用方必须自行承担路由到已下线端点的风险；stale 视图禁止参与 DELTA 基线与跨节点版本比较。</p>
     *
     * @return true 表示允许冷启动加载磁盘缓存供业务读取
     */
    public boolean allowStaleOnStartup() {
        return allowStaleOnStartup;
    }

    /**
     * {@link SdkOptions} 可变构造器：逐项校验参数后构建不可变选项。
     */
    public static final class Builder {
        /** 接入节点地址列表，默认空，构建时必须至少配置一个。 */
        private final List<String> endpoints = new ArrayList<String>();
        /** 客户端标识。 */
        private String clientId = DEFAULT_CLIENT_ID;
        /** 协议版本。 */
        private int protocolVersion = DEFAULT_PROTOCOL_VERSION;
        /** 客户端能力列表；默认声明支持批量心跳。 */
        private List<Capability> capabilities = new ArrayList<Capability>(
                Collections.singletonList(Capability.BATCH_HEARTBEAT));
        /** 断线重连初始退避。 */
        private long reconnectInitialDelayMs = DEFAULT_RECONNECT_INITIAL_DELAY_MS;
        /** 断线重连最大退避。 */
        private long reconnectMaxDelayMs = DEFAULT_RECONNECT_MAX_DELAY_MS;
        /** RPC / 握手超时。 */
        private long rpcTimeoutMs = DEFAULT_RPC_TIMEOUT_MS;
        /** 订阅流 / 快照重试初始退避。 */
        private long retryInitialDelayMs = DEFAULT_RETRY_INITIAL_DELAY_MS;
        /** 订阅流 / 快照重试最大退避。 */
        private long retryMaxDelayMs = DEFAULT_RETRY_MAX_DELAY_MS;
        /** 最大快照分片数。 */
        private int maxSnapshotChunks = DEFAULT_MAX_SNAPSHOT_CHUNKS;
        /** 本地磁盘快照缓存目录；默认 null 表示关闭。 */
        private String localSnapshotDir;
        /** 磁盘缓存总字节上限。 */
        private long maxCacheBytes = DEFAULT_MAX_CACHE_BYTES;
        /** 磁盘缓存服务数上限。 */
        private int maxServices = DEFAULT_MAX_SERVICES;
        /** 磁盘缓存 TTL。 */
        private long cacheTtlMs = DEFAULT_CACHE_TTL_MS;
        /** 是否允许冷启动使用陈旧磁盘视图。 */
        private boolean allowStaleOnStartup;

        private Builder() {
        }

        /** 追加一个接入节点地址，不能为空白；顺序即轮询顺序。 */
        public Builder addEndpoint(String endpoint) {
            if (endpoint == null || endpoint.trim().isEmpty()) {
                throw new IllegalArgumentException("endpoint must not be blank");
            }
            this.endpoints.add(endpoint.trim());
            return this;
        }

        /** 批量设置接入节点地址，至少一个；列表为空或包含空白项立即失败。 */
        public Builder endpoints(List<String> endpoints) {
            if (endpoints == null || endpoints.isEmpty()) {
                throw new IllegalArgumentException("endpoints must not be empty");
            }
            this.endpoints.clear();
            for (String endpoint : endpoints) {
                addEndpoint(endpoint);
            }
            return this;
        }

        /** 设置客户端标识，不能为空白。 */
        public Builder clientId(String clientId) {
            if (clientId == null || clientId.trim().isEmpty()) {
                throw new IllegalArgumentException("clientId must not be blank");
            }
            this.clientId = clientId;
            return this;
        }

        /** 设置协议版本，必须为正数。 */
        public Builder protocolVersion(int protocolVersion) {
            requirePositive(protocolVersion, "protocolVersion");
            this.protocolVersion = protocolVersion;
            return this;
        }

        /** 设置客户端能力列表，null 视为空列表。 */
        public Builder capabilities(List<Capability> capabilities) {
            if (capabilities == null) {
                this.capabilities = new ArrayList<Capability>();
            } else {
                this.capabilities = new ArrayList<Capability>(capabilities);
            }
            return this;
        }

        /** 设置断线重连初始退避（毫秒），必须为正数。 */
        public Builder reconnectInitialDelayMs(long reconnectInitialDelayMs) {
            requirePositive(reconnectInitialDelayMs, "reconnectInitialDelayMs");
            this.reconnectInitialDelayMs = reconnectInitialDelayMs;
            return this;
        }

        /** 设置断线重连最大退避（毫秒），必须为正数且不小于初始退避。 */
        public Builder reconnectMaxDelayMs(long reconnectMaxDelayMs) {
            requirePositive(reconnectMaxDelayMs, "reconnectMaxDelayMs");
            this.reconnectMaxDelayMs = reconnectMaxDelayMs;
            return this;
        }

        /** 设置单次 RPC / 握手超时（毫秒），必须为正数。 */
        public Builder rpcTimeoutMs(long rpcTimeoutMs) {
            requirePositive(rpcTimeoutMs, "rpcTimeoutMs");
            this.rpcTimeoutMs = rpcTimeoutMs;
            return this;
        }

        /** 设置订阅流 / 快照重试初始退避（毫秒），必须为正数。 */
        public Builder retryInitialDelayMs(long retryInitialDelayMs) {
            requirePositive(retryInitialDelayMs, "retryInitialDelayMs");
            this.retryInitialDelayMs = retryInitialDelayMs;
            return this;
        }

        /** 设置订阅流 / 快照重试最大退避（毫秒），必须为正数且不小于初始退避。 */
        public Builder retryMaxDelayMs(long retryMaxDelayMs) {
            requirePositive(retryMaxDelayMs, "retryMaxDelayMs");
            this.retryMaxDelayMs = retryMaxDelayMs;
            return this;
        }

        /** 设置最大快照分片数，必须为正数。 */
        public Builder maxSnapshotChunks(int maxSnapshotChunks) {
            requirePositive(maxSnapshotChunks, "maxSnapshotChunks");
            this.maxSnapshotChunks = maxSnapshotChunks;
            return this;
        }

        /**
         * 指定本地磁盘快照缓存目录以开启磁盘缓存；不调用本方法即保持关闭。
         *
         * <p>目录不存在时会在首次写入时创建；不会自动创建父目录权限，请确保运行账号对目录有读写权限。</p>
         *
         * @param localSnapshotDir 缓存目录路径，不能为空白
         */
        public Builder localSnapshotDir(String localSnapshotDir) {
            if (localSnapshotDir == null || localSnapshotDir.trim().isEmpty()) {
                throw new IllegalArgumentException("localSnapshotDir must not be blank");
            }
            this.localSnapshotDir = localSnapshotDir.trim();
            return this;
        }

        /** 设置磁盘缓存总字节上限，必须为正数。 */
        public Builder maxCacheBytes(long maxCacheBytes) {
            requirePositive(maxCacheBytes, "maxCacheBytes");
            this.maxCacheBytes = maxCacheBytes;
            return this;
        }

        /** 设置磁盘缓存服务数上限，必须为正数。 */
        public Builder maxServices(int maxServices) {
            requirePositive(maxServices, "maxServices");
            this.maxServices = maxServices;
            return this;
        }

        /** 设置磁盘缓存 TTL（毫秒），必须为正数。 */
        public Builder cacheTtlMs(long cacheTtlMs) {
            requirePositive(cacheTtlMs, "cacheTtlMs");
            this.cacheTtlMs = cacheTtlMs;
            return this;
        }

        /**
         * 是否允许冷启动加载陈旧磁盘视图；默认 false。
         *
         * <p><b>安全红线：</b>开启后业务可能看到 {@code stale=true} 的视图，存在路由到已下线端点的风险，
         * 必须显式配置；且必须同时配置 {@link #localSnapshotDir(String)}。</p>
         *
         * @param allowStaleOnStartup true 表示允许冷启动兜底使用磁盘视图
         */
        public Builder allowStaleOnStartup(boolean allowStaleOnStartup) {
            this.allowStaleOnStartup = allowStaleOnStartup;
            return this;
        }

        /**
         * 构建不可变选项：校验 endpoints 非空以及退避上限不小于初始值。
         *
         * @return SDK 选项
         * @throws IllegalArgumentException 校验失败时
         */
        public SdkOptions build() {
            if (endpoints.isEmpty()) {
                throw new IllegalArgumentException("at least one endpoint is required");
            }
            if (reconnectMaxDelayMs < reconnectInitialDelayMs) {
                throw new IllegalArgumentException("reconnectMaxDelayMs must be >= reconnectInitialDelayMs");
            }
            if (retryMaxDelayMs < retryInitialDelayMs) {
                throw new IllegalArgumentException("retryMaxDelayMs must be >= retryInitialDelayMs");
            }
            if (allowStaleOnStartup && localSnapshotDir == null) {
                throw new IllegalArgumentException("allowStaleOnStartup requires localSnapshotDir to be configured");
            }
            return new SdkOptions(this);
        }

        /** 公共正整数校验：参数非正则抛出带参数名的 IllegalArgumentException。 */
        private static void requirePositive(long value, String name) {
            if (value <= 0L) {
                throw new IllegalArgumentException(name + " must be positive");
            }
        }
    }
}
