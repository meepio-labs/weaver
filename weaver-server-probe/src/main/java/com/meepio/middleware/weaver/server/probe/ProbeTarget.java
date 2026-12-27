package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 单个健康探测目标（不可变值对象）：实例键 + 协议 + 实例元数据。
 *
 * <p>探测目标既可能来自 AP 临时实例记录，也可能来自 CP 持久实例投影（后者在 AP 账本中
 * 可能没有记录，但仍通过 AP 健康 overlay 承载探测结果）。探测类型由元数据控制：</p>
 * <ul>
 *   <li>默认（或 {@code probe.type=tcp}）：TCP 建连探测；</li>
 *   <li>{@code probe.type=http} 或 {@code https}：HTTP(S) GET 探测，路径取 {@code probe.path}（默认 {@code /}）；</li>
 *   <li>{@code probe.type=grpc}：gRPC 健康检查协议探测（{@code grpc.health.v1.Health/Check}），
 *       服务名取 {@code probe.grpcService}（默认空串，表示整体服务健康）；</li>
 *   <li>可选 {@code probe.port} 覆盖实际探测端口（不影响实例键中的注册端口），未配置或非法时回退实例端口；</li>
 *   <li>未知 {@code probe.type} 一律判失败，不静默降级为 TCP 以免掩盖配置错误。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象（元数据为有序不可变副本）。</p>
 *
 * @since 0.1.0
 */
public final class ProbeTarget {
    /** 全局元数据键：探测类型（tcp/http/https）。 */
    public static final String METADATA_PROBE_TYPE = "probe.type";
    /** 全局元数据键：HTTP 探测路径。 */
    public static final String METADATA_PROBE_PATH = "probe.path";
    /** 全局元数据键：探测端口覆盖（1..65535；未配置或非法时使用实例注册端口）。 */
    public static final String METADATA_PROBE_PORT = "probe.port";
    /** 全局元数据键：gRPC 健康检查服务名（空串表示检查整体健康）。 */
    public static final String METADATA_PROBE_GRPC_SERVICE = "probe.grpcService";

    /** 目标实例键（含服务键与 host:port）。 */
    private final InstanceKey key;
    /** 实例协议名（http/https/grpc 等，可为空串）。 */
    private final String protocol;
    /** 实例元数据（不可变有序副本）。 */
    private final Map<String, String> metadata;

    /**
     * 构造探测目标。
     *
     * @param key      实例键，不能为空
     * @param protocol 实例协议名，可为 null/空
     * @param metadata 实例元数据，可为 null
     */
    public ProbeTarget(InstanceKey key, String protocol, Map<String, String> metadata) {
        this.key = Objects.requireNonNull(key, "key");
        this.protocol = protocol == null ? "" : protocol;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (metadata != null) {
            copy.putAll(metadata);
        }
        this.metadata = Collections.unmodifiableMap(copy);
    }

    /** @return 实例键 */
    public InstanceKey key() {
        return key;
    }

    /** @return 所属服务键 */
    public ServiceKey serviceKey() {
        return key.serviceKey();
    }

    /** @return 目标主机 */
    public String host() {
        return key.host();
    }

    /** @return 目标端口 */
    public int port() {
        return key.port();
    }

    /**
     * 解析实际探测端口：优先使用元数据 {@code probe.port}（有效范围 1..65535），
     * 缺失、无法解析或越界时回退实例键中的注册端口，避免错误配置导致探测发往无效端口。
     *
     * @return 实际探测端口（1..65535 或实例端口原值）
     */
    public int probePort() {
        String raw = metadata.get(METADATA_PROBE_PORT);
        if (raw == null || raw.trim().isEmpty()) {
            return key.port();
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            return parsed >= 1 && parsed <= 65535 ? parsed : key.port();
        } catch (NumberFormatException ignored) {
            return key.port();
        }
    }

    /**
     * 读取 gRPC 健康检查服务名（元数据 {@code probe.grpcService}），缺失返回空串表示整体健康检查。
     *
     * @return gRPC 健康检查服务名（非 null）
     */
    public String grpcService() {
        String raw = metadata.get(METADATA_PROBE_GRPC_SERVICE);
        return raw == null ? "" : raw.trim();
    }

    /** @return 实例协议名（可能为空串） */
    public String protocol() {
        return protocol;
    }

    /** @return 实例元数据（不可变有序 Map） */
    public Map<String, String> metadata() {
        return metadata;
    }
}
