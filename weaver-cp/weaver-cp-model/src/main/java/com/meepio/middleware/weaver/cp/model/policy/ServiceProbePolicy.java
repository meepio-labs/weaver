package com.meepio.middleware.weaver.cp.model.policy;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;

import java.util.Locale;
import java.util.Objects;

/**
 * CP 服务级主动健康探测策略（权威配置，随 Raft 日志复制与快照持久化）。
 *
 * <p>设计定位（对齐设计 §8.6）：</p>
 * <ul>
 *   <li>探测<b>策略</b>属于 CP 静态配置：是否开启、探测协议、HTTP 路径、覆盖端口、gRPC 健康服务名、
 *       探测间隔/超时、失败/成功阈值，写走 Raft；</li>
 *   <li>探测<b>结果</b>永远只写 AP 健康 overlay，不写 CP、不进 Raft；本对象不包含任何健康状态字段；</li>
 *   <li>策略以服务键（命名空间 + 服务名 + 集群）为维度；未配置策略的服务沿用节点全局默认探测参数，
 *       配置且 {@code enabled=false} 的服务明确关闭探测；</li>
 *   <li>字段全部在构造时校验并归一化，保证进入日志与快照的内容是规范形式，所有副本解码结果一致。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ServiceProbePolicy {
    /** 探测类型：TCP 建连探测（默认类型）。 */
    public static final String TYPE_TCP = "tcp";
    /** 探测类型：HTTP GET 探测。 */
    public static final String TYPE_HTTP = "http";
    /** 探测类型：HTTPS GET 探测。 */
    public static final String TYPE_HTTPS = "https";
    /** 探测类型：gRPC 健康检查协议探测（grpc.health.v1.Health/Check）。 */
    public static final String TYPE_GRPC = "grpc";
    /** 默认 HTTP 探测路径。 */
    public static final String DEFAULT_PATH = "/";
    /** 默认探测类型。 */
    public static final String DEFAULT_PROBE_TYPE = TYPE_TCP;
    /** 默认覆盖端口：0 表示不覆盖，使用实例注册端口。 */
    public static final int DEFAULT_PORT = 0;
    /** 默认 gRPC 健康检查服务名：空串表示检查服务端整体健康。 */
    public static final String DEFAULT_GRPC_SERVICE = "";
    /** 默认探测间隔（毫秒），与节点全局默认值保持一致。 */
    public static final long DEFAULT_INTERVAL_MS = 5_000L;
    /** 默认单次探测超时（毫秒），与节点全局默认值保持一致。 */
    public static final long DEFAULT_TIMEOUT_MS = 1_000L;
    /** 默认连续失败阈值，与节点全局默认值保持一致。 */
    public static final int DEFAULT_FAILURE_THRESHOLD = 3;
    /** 默认连续成功阈值，与节点全局默认值保持一致。 */
    public static final int DEFAULT_SUCCESS_THRESHOLD = 2;

    /** 所属服务键，非空。 */
    private final CpServiceKey serviceKey;
    /** 是否启用该服务的主动探测；false 表示明确关闭。 */
    private final boolean enabled;
    /** 归一化后的探测类型（tcp/http/https/grpc，小写）。 */
    private final String probeType;
    /** 归一化后的 HTTP(S) 探测路径，始终以 {@code /} 开头。 */
    private final String path;
    /** 覆盖探测端口：0 表示使用实例注册端口，否则为 1..65535。 */
    private final int port;
    /** gRPC 健康检查服务名；空串表示检查整体服务健康。 */
    private final String grpcService;
    /** 探测基础间隔（毫秒，正数）。 */
    private final long intervalMs;
    /** 单次探测超时（毫秒，正数）。 */
    private final long timeoutMs;
    /** 连续失败判定阈值（正整数）。 */
    private final int failureThreshold;
    /** 连续成功判定阈值（正整数）。 */
    private final int successThreshold;
    /** 最后更新时间（毫秒），来自命令 proposedAtMs，保证多副本确定性。 */
    private final long updatedAtMs;

    private ServiceProbePolicy(CpServiceKey serviceKey, boolean enabled, String probeType, String path, int port,
                               String grpcService, long intervalMs, long timeoutMs, int failureThreshold,
                               int successThreshold, long updatedAtMs) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.enabled = enabled;
        this.probeType = normalizeProbeType(probeType);
        this.path = normalizePath(path);
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be 0 or between 1 and 65535: " + port);
        }
        this.port = port;
        this.grpcService = grpcService == null ? DEFAULT_GRPC_SERVICE : grpcService.trim();
        if (intervalMs <= 0L) {
            throw new IllegalArgumentException("intervalMs must be positive: " + intervalMs);
        }
        if (timeoutMs <= 0L) {
            throw new IllegalArgumentException("timeoutMs must be positive: " + timeoutMs);
        }
        if (failureThreshold <= 0) {
            throw new IllegalArgumentException("failureThreshold must be positive: " + failureThreshold);
        }
        if (successThreshold <= 0) {
            throw new IllegalArgumentException("successThreshold must be positive: " + successThreshold);
        }
        this.intervalMs = intervalMs;
        this.timeoutMs = timeoutMs;
        this.failureThreshold = failureThreshold;
        this.successThreshold = successThreshold;
        this.updatedAtMs = updatedAtMs;
    }

    /**
     * 构造服务级探测策略（全字段显式传入）。
     *
     * @param serviceKey       服务键，不能为空
     * @param enabled          是否启用该服务探测
     * @param probeType        探测类型（tcp/http/https/grpc，大小写不敏感）
     * @param path             HTTP(S) 探测路径（空串归一化为 {@code /}，缺少前导斜杠自动补全）
     * @param port             覆盖端口（0 表示使用实例端口，否则 1..65535）
     * @param grpcService      gRPC 健康检查服务名，null 归一化为空串
     * @param intervalMs       探测间隔（毫秒，正数）
     * @param timeoutMs        单次探测超时（毫秒，正数）
     * @param failureThreshold 连续失败阈值（正整数）
     * @param successThreshold 连续成功阈值（正整数）
     * @param updatedAtMs      更新时间（毫秒，来自命令 proposedAtMs）
     * @return 不可变探测策略
     */
    public static ServiceProbePolicy of(CpServiceKey serviceKey, boolean enabled, String probeType, String path,
                                        int port, String grpcService, long intervalMs, long timeoutMs,
                                        int failureThreshold, int successThreshold, long updatedAtMs) {
        return new ServiceProbePolicy(serviceKey, enabled, probeType, path, port, grpcService, intervalMs,
                timeoutMs, failureThreshold, successThreshold, updatedAtMs);
    }

    /**
     * 使用默认参数构造服务级探测策略（便于管理面省略可选字段时快速构造）。
     *
     * @param serviceKey  服务键，不能为空
     * @param enabled     是否启用
     * @param probeType   探测类型
     * @param path        HTTP(S) 探测路径
     * @param updatedAtMs 更新时间
     * @return 不可变探测策略
     */
    public static ServiceProbePolicy withDefaults(CpServiceKey serviceKey, boolean enabled, String probeType,
                                                  String path, long updatedAtMs) {
        return new ServiceProbePolicy(serviceKey, enabled, probeType, path, DEFAULT_PORT, DEFAULT_GRPC_SERVICE,
                DEFAULT_INTERVAL_MS, DEFAULT_TIMEOUT_MS, DEFAULT_FAILURE_THRESHOLD, DEFAULT_SUCCESS_THRESHOLD,
                updatedAtMs);
    }

    /** 校验并归一化探测类型：只接受 tcp/http/https/grpc，统一转小写。 */
    private static String normalizeProbeType(String raw) {
        if (raw == null) {
            throw new IllegalArgumentException("probeType must not be null");
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if (!TYPE_TCP.equals(normalized) && !TYPE_HTTP.equals(normalized) && !TYPE_HTTPS.equals(normalized)
                && !TYPE_GRPC.equals(normalized)) {
            throw new IllegalArgumentException("unsupported probeType: " + raw);
        }
        return normalized;
    }

    /** 归一化探测路径：空白归一化为 {@code /}，非空时确保以 {@code /} 开头。 */
    private static String normalizePath(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            return DEFAULT_PATH;
        }
        String normalized = raw.trim();
        return normalized.startsWith("/") ? normalized : "/" + normalized;
    }

    /** @return 所属服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 是否启用该服务探测 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 探测类型（小写 tcp/http/https/grpc） */
    public String probeType() {
        return probeType;
    }

    /** @return 归一化 HTTP(S) 探测路径 */
    public String path() {
        return path;
    }

    /** @return 覆盖探测端口；0 表示使用实例注册端口 */
    public int port() {
        return port;
    }

    /** @return gRPC 健康检查服务名（可能为空串） */
    public String grpcService() {
        return grpcService;
    }

    /** @return 探测间隔（毫秒） */
    public long intervalMs() {
        return intervalMs;
    }

    /** @return 单次探测超时（毫秒） */
    public long timeoutMs() {
        return timeoutMs;
    }

    /** @return 连续失败阈值 */
    public int failureThreshold() {
        return failureThreshold;
    }

    /** @return 连续成功阈值 */
    public int successThreshold() {
        return successThreshold;
    }

    /** @return 更新时间（毫秒） */
    public long updatedAtMs() {
        return updatedAtMs;
    }

    /** 基于全部字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ServiceProbePolicy)) {
            return false;
        }
        ServiceProbePolicy that = (ServiceProbePolicy) o;
        return enabled == that.enabled && port == that.port && intervalMs == that.intervalMs
                && timeoutMs == that.timeoutMs && failureThreshold == that.failureThreshold
                && successThreshold == that.successThreshold && updatedAtMs == that.updatedAtMs
                && serviceKey.equals(that.serviceKey) && probeType.equals(that.probeType)
                && path.equals(that.path) && grpcService.equals(that.grpcService);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(serviceKey, enabled, probeType, path, port, grpcService, intervalMs, timeoutMs,
                failureThreshold, successThreshold, updatedAtMs);
    }

    /** 可读文本形式，便于日志与排障。 */
    @Override
    public String toString() {
        return "ServiceProbePolicy{service=" + serviceKey + ", enabled=" + enabled + ", type=" + probeType
                + ", path=" + path + ", port=" + port + ", grpcService=" + grpcService
                + ", intervalMs=" + intervalMs + ", timeoutMs=" + timeoutMs
                + ", failureThreshold=" + failureThreshold + ", successThreshold=" + successThreshold
                + ", updatedAtMs=" + updatedAtMs + '}';
    }
}
