package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Weaver SDK 的 Spring / Spring Boot 统一配置（前缀 {@code discovery}，与设计基线 §10.5 / §20.5 对齐）。
 *
 * <p><b>设计意图：</b></p>
 * <ul>
 *   <li>三种接入形态（普通 Java / Spring / Spring Boot 2 与 3）共享同一套配置项与默认值，
 *       差异只在装配方式；</li>
 *   <li>本类只使用 JDK 基础类型、{@link Duration} 与 {@code List}，避免 Spring Boot 2/3
 *       绑定器差异以及 {@code javax}/{@code jakarta} 分裂；</li>
 *   <li>本类是纯 Java Bean，不依赖 Spring，既可被 Boot 的 {@code @ConfigurationProperties} 绑定，
 *       也可被普通 Spring 的 {@code DiscoveryPropertyBinder} 绑定。</li>
 * </ul>
 *
 * <p><b>安全红线：</b>磁盘缓存相关配置默认关闭；{@code allowStaleOnStartup=true} 必须同时配置
 * {@code localSnapshotDir}，且 stale 视图只用于冷启动兜底，不参与版本比较、不作为 DELTA 基线。</p>
 */
public class DiscoveryProperties {
    /** SDK 默认客户端标识，与 {@code SdkOptions} 保持一致。 */
    public static final String DEFAULT_CLIENT_ID = "weaver-sdk";

    /** 是否启用自动装配；{@code false} 时整体退出装配（不创建任何 Weaver Bean）。 */
    private boolean enabled = true;
    /** 生命周期是否随容器自动启停；默认 true。设为 false 时由业务手工调用 start/stop。 */
    private boolean autoStartup = true;
    /** 接入节点地址列表（至少一个），顺序即轮询顺序。 */
    private List<String> endpoints = new ArrayList<String>();
    /** 客户端标识，默认 {@code weaver-sdk}。 */
    private String clientId = DEFAULT_CLIENT_ID;
    /** 协议版本，默认 1。 */
    private int protocolVersion = 1;
    /** 断线重连初始退避，默认 500ms。 */
    private Duration reconnectInitialDelay = Duration.ofMillis(500L);
    /** 断线重连最大退避，默认 5s。 */
    private Duration reconnectMaxDelay = Duration.ofSeconds(5L);
    /** RPC / 握手超时，默认 5s。 */
    private Duration rpcTimeout = Duration.ofSeconds(5L);
    /** 订阅 / 快照重试初始退避，默认 200ms。 */
    private Duration retryInitialDelay = Duration.ofMillis(200L);
    /** 订阅 / 快照重试最大退避，默认 5s。 */
    private Duration retryMaxDelay = Duration.ofSeconds(5L);
    /** 最大快照分片数，默认 4096。 */
    private int maxSnapshotChunks = 4096;
    /** 本地磁盘快照缓存目录；默认 null 表示关闭磁盘缓存。 */
    private String localSnapshotDir;
    /** 磁盘缓存总字节上限，默认 64MB。 */
    private long maxCacheBytes = 64L * 1024L * 1024L;
    /** 磁盘缓存服务数上限，默认 256。 */
    private int maxServices = 256;
    /** 磁盘缓存 TTL，默认 24h。 */
    private Duration cacheTtl = Duration.ofHours(24L);
    /** 是否允许冷启动加载并使用 stale 磁盘视图，默认 false（安全红线）。 */
    private boolean allowStaleOnStartup;
    /** 是否在客户端启动后自动注册 {@link #instances} 声明的实例，默认 false。 */
    private boolean autoRegister;
    /** 自动注册的实例声明列表（仅 {@code autoRegister=true} 时生效且不能为空）。 */
    private List<RegistrationProperties> instances = new ArrayList<RegistrationProperties>();

    /** @return 是否启用自动装配 */
    public boolean isEnabled() {
        return enabled;
    }

    /** @param enabled false 表示完全退出自动装配 */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** @return 生命周期是否自动启停 */
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** @param autoStartup false 时由业务手工控制客户端启停 */
    public void setAutoStartup(boolean autoStartup) {
        this.autoStartup = autoStartup;
    }

    /** @return 接入节点地址列表（可变，Boot 绑定器直接写入） */
    public List<String> getEndpoints() {
        return endpoints;
    }

    /** @param endpoints 接入节点地址；null 时重置为空列表 */
    public void setEndpoints(List<String> endpoints) {
        this.endpoints = endpoints == null ? new ArrayList<String>() : endpoints;
    }

    /** @return 客户端标识 */
    public String getClientId() {
        return clientId;
    }

    /** @param clientId 客户端标识 */
    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    /** @return 协议版本 */
    public int getProtocolVersion() {
        return protocolVersion;
    }

    /** @param protocolVersion 协议版本 */
    public void setProtocolVersion(int protocolVersion) {
        this.protocolVersion = protocolVersion;
    }

    /** @return 断线重连初始退避 */
    public Duration getReconnectInitialDelay() {
        return reconnectInitialDelay;
    }

    /** @param reconnectInitialDelay 断线重连初始退避 */
    public void setReconnectInitialDelay(Duration reconnectInitialDelay) {
        this.reconnectInitialDelay = reconnectInitialDelay;
    }

    /** @return 断线重连最大退避 */
    public Duration getReconnectMaxDelay() {
        return reconnectMaxDelay;
    }

    /** @param reconnectMaxDelay 断线重连最大退避 */
    public void setReconnectMaxDelay(Duration reconnectMaxDelay) {
        this.reconnectMaxDelay = reconnectMaxDelay;
    }

    /** @return RPC / 握手超时 */
    public Duration getRpcTimeout() {
        return rpcTimeout;
    }

    /** @param rpcTimeout RPC / 握手超时 */
    public void setRpcTimeout(Duration rpcTimeout) {
        this.rpcTimeout = rpcTimeout;
    }

    /** @return 订阅 / 快照重试初始退避 */
    public Duration getRetryInitialDelay() {
        return retryInitialDelay;
    }

    /** @param retryInitialDelay 订阅 / 快照重试初始退避 */
    public void setRetryInitialDelay(Duration retryInitialDelay) {
        this.retryInitialDelay = retryInitialDelay;
    }

    /** @return 订阅 / 快照重试最大退避 */
    public Duration getRetryMaxDelay() {
        return retryMaxDelay;
    }

    /** @param retryMaxDelay 订阅 / 快照重试最大退避 */
    public void setRetryMaxDelay(Duration retryMaxDelay) {
        this.retryMaxDelay = retryMaxDelay;
    }

    /** @return 最大快照分片数 */
    public int getMaxSnapshotChunks() {
        return maxSnapshotChunks;
    }

    /** @param maxSnapshotChunks 最大快照分片数 */
    public void setMaxSnapshotChunks(int maxSnapshotChunks) {
        this.maxSnapshotChunks = maxSnapshotChunks;
    }

    /** @return 本地磁盘快照缓存目录（null 表示关闭） */
    public String getLocalSnapshotDir() {
        return localSnapshotDir;
    }

    /** @param localSnapshotDir 本地磁盘快照缓存目录 */
    public void setLocalSnapshotDir(String localSnapshotDir) {
        this.localSnapshotDir = localSnapshotDir;
    }

    /** @return 磁盘缓存字节上限 */
    public long getMaxCacheBytes() {
        return maxCacheBytes;
    }

    /** @param maxCacheBytes 磁盘缓存字节上限 */
    public void setMaxCacheBytes(long maxCacheBytes) {
        this.maxCacheBytes = maxCacheBytes;
    }

    /** @return 磁盘缓存服务数上限 */
    public int getMaxServices() {
        return maxServices;
    }

    /** @param maxServices 磁盘缓存服务数上限 */
    public void setMaxServices(int maxServices) {
        this.maxServices = maxServices;
    }

    /** @return 磁盘缓存 TTL */
    public Duration getCacheTtl() {
        return cacheTtl;
    }

    /** @param cacheTtl 磁盘缓存 TTL */
    public void setCacheTtl(Duration cacheTtl) {
        this.cacheTtl = cacheTtl;
    }

    /** @return 是否允许冷启动使用 stale 视图 */
    public boolean isAllowStaleOnStartup() {
        return allowStaleOnStartup;
    }

    /** @param allowStaleOnStartup 是否允许冷启动使用 stale 视图 */
    public void setAllowStaleOnStartup(boolean allowStaleOnStartup) {
        this.allowStaleOnStartup = allowStaleOnStartup;
    }

    /** @return 是否自动注册配置的实例 */
    public boolean isAutoRegister() {
        return autoRegister;
    }

    /** @param autoRegister 是否自动注册配置的实例 */
    public void setAutoRegister(boolean autoRegister) {
        this.autoRegister = autoRegister;
    }

    /** @return 自动注册实例声明列表（可变，Boot 绑定器直接写入） */
    public List<RegistrationProperties> getInstances() {
        return instances;
    }

    /** @param instances 自动注册实例声明列表；null 时重置为空列表 */
    public void setInstances(List<RegistrationProperties> instances) {
        this.instances = instances == null ? new ArrayList<RegistrationProperties>() : instances;
    }

    /**
     * 将 Spring 配置转换为核心 SDK 的不可变 {@link SdkOptions}。
     *
     * <p>这里集中做语义校验（例如地址不能为空、allowStaleOnStartup 依赖磁盘目录），
     * 出错直接抛出带配置键名的 {@link IllegalArgumentException}，避免启动后静默降级。</p>
     *
     * @return 校验通过的 SDK 选项
     * @throws IllegalArgumentException 配置缺失或非法时
     */
    public SdkOptions toSdkOptions() {
        if (endpoints == null || endpoints.isEmpty()) {
            throw new IllegalArgumentException("discovery.endpoints must not be empty");
        }
        SdkOptions.Builder builder = SdkOptions.builder();
        for (String endpoint : endpoints) {
            if (endpoint == null || endpoint.trim().isEmpty()) {
                throw new IllegalArgumentException("discovery.endpoints must not contain blank entries");
            }
            builder.addEndpoint(endpoint);
        }
        if (clientId == null || clientId.trim().isEmpty()) {
            throw new IllegalArgumentException("discovery.client-id must not be blank");
        }
        builder.clientId(clientId.trim());
        builder.protocolVersion(protocolVersion);
        builder.reconnectInitialDelayMs(positiveMillis(reconnectInitialDelay, "discovery.reconnect-initial-delay"));
        builder.reconnectMaxDelayMs(positiveMillis(reconnectMaxDelay, "discovery.reconnect-max-delay"));
        builder.rpcTimeoutMs(positiveMillis(rpcTimeout, "discovery.rpc-timeout"));
        builder.retryInitialDelayMs(positiveMillis(retryInitialDelay, "discovery.retry-initial-delay"));
        builder.retryMaxDelayMs(positiveMillis(retryMaxDelay, "discovery.retry-max-delay"));
        if (maxSnapshotChunks <= 0) {
            throw new IllegalArgumentException("discovery.max-snapshot-chunks must be positive");
        }
        builder.maxSnapshotChunks(maxSnapshotChunks);
        if (maxCacheBytes <= 0L) {
            throw new IllegalArgumentException("discovery.max-cache-bytes must be positive");
        }
        if (maxServices <= 0) {
            throw new IllegalArgumentException("discovery.max-services must be positive");
        }
        builder.maxCacheBytes(maxCacheBytes);
        builder.maxServices(maxServices);
        builder.cacheTtlMs(positiveMillis(cacheTtl, "discovery.cache-ttl"));
        if (localSnapshotDir != null && !localSnapshotDir.trim().isEmpty()) {
            builder.localSnapshotDir(localSnapshotDir.trim());
        }
        if (allowStaleOnStartup) {
            // 安全红线：允许 stale 必须同时显式配置本地缓存目录（SdkOptions 也会二次校验）。
            if (localSnapshotDir == null || localSnapshotDir.trim().isEmpty()) {
                throw new IllegalArgumentException(
                        "discovery.allow-stale-on-startup=true requires discovery.local-snapshot-dir to be configured");
            }
            builder.allowStaleOnStartup(true);
        }
        return builder.build();
    }

    /**
     * 解析自动注册实例列表：仅当 {@code autoRegister=true} 时生效。
     *
     * <p>开启自动注册但未声明任何实例属于配置错误，启动阶段直接失败，避免"以为注册了实际没注册"。</p>
     *
     * @return 待注册实例列表；未开启自动注册时返回空列表
     * @throws IllegalArgumentException 开启自动注册但实例列表为空或实例字段非法时
     */
    public List<InstanceRegistration> toAutoRegistrations() {
        if (!autoRegister) {
            return Collections.emptyList();
        }
        if (instances == null || instances.isEmpty()) {
            throw new IllegalArgumentException(
                    "discovery.auto-register=true requires at least one discovery.instances entry");
        }
        List<InstanceRegistration> result = new ArrayList<InstanceRegistration>(instances.size());
        for (RegistrationProperties instance : instances) {
            if (instance == null) {
                throw new IllegalArgumentException("discovery.instances must not contain null entries");
            }
            result.add(instance.toProto());
        }
        return Collections.unmodifiableList(result);
    }

    /** 将 Duration 转为毫秒并校验为正数；null 或非正数抛出带配置键名的异常。 */
    private static long positiveMillis(Duration duration, String key) {
        if (duration == null) {
            throw new IllegalArgumentException(key + " must not be null");
        }
        long millis = duration.toMillis();
        if (millis <= 0L) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        return millis;
    }
}
