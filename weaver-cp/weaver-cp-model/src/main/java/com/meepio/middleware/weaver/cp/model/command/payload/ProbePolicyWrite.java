package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;

import java.util.Objects;

/**
 * 服务级探测策略写入载荷：声明某服务的主动健康探测开启开关与探测参数。
 *
 * <p>字段语义与校验规则由状态机在 apply 时通过 {@code ServiceProbePolicy} 统一完成，
 * 保证同一份载荷在所有副本得到完全一致的规范对象；{@code updatedAtMs} 由状态机使用日志
 * {@code proposedAtMs} 生成，不进入本载荷，避免不同副本使用本地时钟。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ProbePolicyWrite implements CpWritePayload {
    /** 所属服务键，非空。 */
    private final CpServiceKey serviceKey;
    /** 是否启用该服务探测。 */
    private final boolean enabled;
    /** 探测类型（tcp/http/https/grpc）。 */
    private final String probeType;
    /** HTTP(S) 探测路径。 */
    private final String path;
    /** 覆盖端口（0 表示使用实例注册端口）。 */
    private final int port;
    /** gRPC 健康检查服务名（空串表示整体健康）。 */
    private final String grpcService;
    /** 探测间隔（毫秒）。 */
    private final long intervalMs;
    /** 单次探测超时（毫秒）。 */
    private final long timeoutMs;
    /** 连续失败阈值。 */
    private final int failureThreshold;
    /** 连续成功阈值。 */
    private final int successThreshold;

    private ProbePolicyWrite(CpServiceKey serviceKey, boolean enabled, String probeType, String path, int port,
                             String grpcService, long intervalMs, long timeoutMs, int failureThreshold,
                             int successThreshold) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.enabled = enabled;
        this.probeType = Objects.requireNonNull(probeType, "probeType");
        this.path = path == null ? "" : path;
        this.port = port;
        this.grpcService = grpcService == null ? "" : grpcService;
        this.intervalMs = intervalMs;
        this.timeoutMs = timeoutMs;
        this.failureThreshold = failureThreshold;
        this.successThreshold = successThreshold;
    }

    /**
     * 构造探测策略写入载荷。
     *
     * @param serviceKey       服务键，不能为空
     * @param enabled          是否启用
     * @param probeType        探测类型，不能为空
     * @param path             HTTP(S) 探测路径，null 归一化为空串
     * @param port             覆盖端口（0 表示使用实例端口）
     * @param grpcService      gRPC 健康检查服务名，null 归一化为空串
     * @param intervalMs       探测间隔（毫秒）
     * @param timeoutMs        单次探测超时（毫秒）
     * @param failureThreshold 连续失败阈值
     * @param successThreshold 连续成功阈值
     * @return 不可变载荷
     */
    public static ProbePolicyWrite of(CpServiceKey serviceKey, boolean enabled, String probeType, String path,
                                      int port, String grpcService, long intervalMs, long timeoutMs,
                                      int failureThreshold, int successThreshold) {
        return new ProbePolicyWrite(serviceKey, enabled, probeType, path, port, grpcService, intervalMs,
                timeoutMs, failureThreshold, successThreshold);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_PROBE_POLICY;
    }

    /** @return 服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 是否启用 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 探测类型 */
    public String probeType() {
        return probeType;
    }

    /** @return HTTP(S) 探测路径 */
    public String path() {
        return path;
    }

    /** @return 覆盖端口（0 表示实例端口） */
    public int port() {
        return port;
    }

    /** @return gRPC 健康检查服务名 */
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
}
