package com.meepio.middleware.weaver.ap.model.instance;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 临时实例注册载荷（不可变）。
 *
 * <p>约束：不包含 {@code sessionId}（实例由当前 {@code OpenSession} 流隐式绑定会话），
 * 也不包含权重（权重属于 CP 策略投影，不在 AP 注册载荷中携带）。构造时复用
 * {@link InstanceKey#of} 校验端点合法性。</p>
 */
public final class InstanceRegistration {
    /** 默认集群名：调用方未显式指定时使用的约定值（需显式传入，不做静默填充）。 */
    public static final String DEFAULT_CLUSTER = "default";

    /** 所属服务。 */
    private final ServiceKey serviceKey;
    /** 实例主机。 */
    private final String host;
    /** 实例端口。 */
    private final int port;
    /** 元数据，按 key 排序且不可变；null 值归一化为 ""。 */
    private final Map<String, String> metadata;
    /** 协议，空值归一化为 ""。 */
    private final String protocol;
    /** 可用区，空值归一化为 ""。 */
    private final String zone;
    /** 地域，空值归一化为 ""。 */
    private final String region;
    /** 版本，空值归一化为 ""。 */
    private final String version;
    /** 实例所属集群，必填非空（用于实例分组/可选过滤，不参与服务键）。 */
    private final String cluster;

    private InstanceRegistration(ServiceKey serviceKey, String host, int port, Map<String, String> metadata,
                                 String protocol, String zone, String region, String version, String cluster) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        // 复用 InstanceKey 的 host/port 校验规则，非法端点构造阶段即失败。
        InstanceKey.of(serviceKey, host, port);
        this.host = host;
        this.port = port;
        this.metadata = immutableSorted(metadata);
        this.protocol = nullToEmpty(protocol);
        this.zone = nullToEmpty(zone);
        this.region = nullToEmpty(region);
        this.version = nullToEmpty(version);
        if (cluster == null || cluster.isEmpty()) {
            throw new IllegalArgumentException("cluster must not be empty");
        }
        this.cluster = cluster;
    }

    /**
     * 构造注册载荷。
     *
     * @param serviceKey 所属服务，非空
     * @param host       主机，非空
     * @param port       端口 1..65535
     * @param metadata   元数据，可为 null
     * @param protocol   协议，可为 null
     * @param zone       可用区，可为 null
     * @param region     地域，可为 null
     * @param version    版本，可为 null
     * @param cluster    实例所属集群，必填非空（默认集群也需显式传 {@code "default"}）
     * @return 不可变注册载荷
     */
    public static InstanceRegistration of(ServiceKey serviceKey, String host, int port, Map<String, String> metadata,
                                          String protocol, String zone, String region, String version,
                                          String cluster) {
        return new InstanceRegistration(serviceKey, host, port, metadata, protocol, zone, region, version, cluster);
    }

    /** @return 对应实例自然键 */
    public InstanceKey instanceKey() {
        return InstanceKey.of(serviceKey, host, port);
    }

    /** @return 所属服务 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 主机 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /** @return 元数据（不可变、按 key 排序） */
    public Map<String, String> metadata() {
        return metadata;
    }

    /** @return 协议 */
    public String protocol() {
        return protocol;
    }

    /** @return 可用区 */
    public String zone() {
        return zone;
    }

    /** @return 地域 */
    public String region() {
        return region;
    }

    /** @return 版本 */
    public String version() {
        return version;
    }

    /** @return 实例所属集群 */
    public String cluster() {
        return cluster;
    }

    /** 复制为按 key 排序的不可变 map；null key 非法，null value 转为 ""。 */
    private static Map<String, String> immutableSorted(Map<String, String> input) {
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (input != null) {
            for (Map.Entry<String, String> entry : input.entrySet()) {
                if (entry.getKey() == null) {
                    throw new IllegalArgumentException("metadata key must not be null");
                }
                copy.put(entry.getKey(), entry.getValue() == null ? "" : entry.getValue());
            }
        }
        return Collections.unmodifiableMap(copy);
    }

    /** null 字符串归一化为 ""。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
