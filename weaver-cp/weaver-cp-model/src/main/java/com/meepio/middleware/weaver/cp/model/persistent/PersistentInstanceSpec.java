package com.meepio.middleware.weaver.cp.model.persistent;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 持久实例的业务属性（不含键与版本字段），用于表达一次 CP 写请求中声明的目标内容。
 *
 * <p>把“业务内容”与“状态元数据（resourceVersion/updatedAtMs）”分开，
 * 这样写入幂等比较、注册更新与快照恢复都能复用同一结构。</p>
 *
 * <p>线程安全：不可变；metadata 拷贝到按 key 排序的不可变 TreeMap，
 * 保证稳定性与序列化一致性。</p>
 */
public final class PersistentInstanceSpec {
    /** 默认集群名：调用方未显式指定时使用的约定值（需显式传入，不做静默填充）。 */
    public static final String DEFAULT_CLUSTER = "default";

    /** 实例稳定标识，非空。 */
    private final String instanceId;
    /** 是否启用；禁用实例仍保留在 CP 中但不参与业务路由。 */
    private final boolean enabled;
    /** 权重，必须非负。 */
    private final int weight;
    /** 实例元数据（按 key 排序的不可变映射）。 */
    private final Map<String, String> metadata;
    /** 协议（http/grpc 等），空值归一化为空串。 */
    private final String protocol;
    /** 可用区，空值归一化为空串。 */
    private final String zone;
    /** 地域，空值归一化为空串。 */
    private final String region;
    /** 实例版本，空值归一化为空串。 */
    private final String version;
    /** 实例所属集群，必填非空（实例属性，不参与服务键）。 */
    private final String cluster;

    private PersistentInstanceSpec(String instanceId, boolean enabled, int weight, Map<String, String> metadata,
                                   String protocol, String zone, String region, String version, String cluster) {
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId");
        if (instanceId.isEmpty()) {
            throw new IllegalArgumentException("instanceId must not be empty");
        }
        if (weight < 0) {
            throw new IllegalArgumentException("weight must be non-negative: " + weight);
        }
        this.enabled = enabled;
        this.weight = weight;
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
     * 构造持久实例属性。
     *
     * @param instanceId 实例稳定标识，非空
     * @param enabled    是否启用
     * @param weight     权重，非负
     * @param metadata   元数据，可为 null；键值均按字符串归一化
     * @param protocol   协议，可为 null
     * @param zone       可用区，可为 null
     * @param region     地域，可为 null
     * @param version    版本，可为 null
     * @param cluster    实例所属集群，必填非空（默认集群也需显式传 {@code "default"}）
     * @return 不可变属性对象
     */
    public static PersistentInstanceSpec of(String instanceId, boolean enabled, int weight,
                                            Map<String, String> metadata, String protocol, String zone,
                                            String region, String version, String cluster) {
        return new PersistentInstanceSpec(instanceId, enabled, weight, metadata, protocol, zone, region, version,
                cluster);
    }

    /** @return 实例稳定标识 */
    public String instanceId() {
        return instanceId;
    }

    /** @return 是否启用 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 权重 */
    public int weight() {
        return weight;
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

    /** 基于全部业务字段判断相等（用于幂等/无变化判断）。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PersistentInstanceSpec)) {
            return false;
        }
        PersistentInstanceSpec that = (PersistentInstanceSpec) o;
        return enabled == that.enabled && weight == that.weight && instanceId.equals(that.instanceId)
                && metadata.equals(that.metadata) && protocol.equals(that.protocol) && zone.equals(that.zone)
                && region.equals(that.region) && version.equals(that.version) && cluster.equals(that.cluster);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(instanceId, enabled, weight, metadata, protocol, zone, region, version, cluster);
    }

    /** 拷贝并按 key 排序后包装为不可变 Map，屏蔽外部修改并稳定序列化顺序。 */
    private static Map<String, String> immutableSorted(Map<String, String> input) {
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (input != null) {
            for (Map.Entry<String, String> entry : input.entrySet()) {
                copy.put(String.valueOf(entry.getKey()), entry.getValue() == null ? "" : entry.getValue());
            }
        }
        return Collections.unmodifiableMap(copy);
    }

    /** null 字符串归一化为空串。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
