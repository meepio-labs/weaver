package com.meepio.middleware.weaver.ap.push.view;

import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 客户端可见的实例投影（{@code ClientServiceSnapshot} 的成员项）。
 * <p>
 * 严格的安全边界：只包含业务路由需要的字段——实例键、实例 ID、持久性、收敛后的健康状态、
 * 权重、启用位、metadata 与协议/机房/区域/版本等；<strong>不包含</strong> anchor、
 * 墓碑标记、源 epoch/seq、健康 overlay 明细等内部字段，避免内部同步元数据泄漏给 SDK。
 * <p>
 * 不可变：构造时防御性拷贝 metadata 并转为有序不可变 Map，保证摘要计算与序列化顺序稳定。
 */
public final class ClientInstanceView {
    /** 实例键（服务 + 主机等定位信息）。 */
    private final InstanceKey key;
    /** 实例 ID（服务端分配）。 */
    private final String instanceId;
    /** 持久性：临时实例（会话续租）或持久实例（CP 权威）。 */
    private final Durability durability;
    /** 收敛后的健康状态（多探测节点 overlay 的 HLC 裁决结果）。 */
    private final HealthStatus health;
    /** 路由权重（当前 M1 装配时统一为 0，真实策略在 M2 由 CP 投影）。 */
    private final int weight;
    /** 是否启用（当前装配统一为 true，禁用策略在 M2 由 CP 投影）。 */
    private final boolean enabled;
    /** 业务 metadata（按 key 排序的不可变副本）。 */
    private final Map<String, String> metadata;
    /** 协议类型（如 HTTP/GRPC），空值归一为空串。 */
    private final String protocol;
    /** 可用区，空值归一为空串。 */
    private final String zone;
    /** 地域/机房区域，空值归一为空串。 */
    private final String region;
    /** 实例版本号，空值归一为空串。 */
    private final String version;
    /** 实例所属集群（实例属性，用于客户端按 cluster 过滤/路由）。 */
    private final String cluster;
    /** 临时实例是否存活（M1 投影为 true，过滤墓碑在装配阶段完成）。 */
    private final boolean ephemeralAlive;

    /** 构造不可变客户端实例视图：metadata 用 TreeMap 拷贝保证顺序稳定，字符串 null 归一为空串。 */
    public ClientInstanceView(InstanceKey key, String instanceId, Durability durability, HealthStatus health,
                              int weight, boolean enabled, Map<String, String> metadata, String protocol,
                              String zone, String region, String version, String cluster, boolean ephemeralAlive) {
        this.key = Objects.requireNonNull(key, "key");
        this.instanceId = instanceId;
        this.durability = durability;
        this.health = health;
        this.weight = weight;
        this.enabled = enabled;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (metadata != null) {
            copy.putAll(metadata);
        }
        this.metadata = Collections.unmodifiableMap(copy);
        this.protocol = protocol == null ? "" : protocol;
        this.zone = zone == null ? "" : zone;
        this.region = region == null ? "" : region;
        this.version = version == null ? "" : version;
        this.cluster = cluster == null ? "" : cluster;
        this.ephemeralAlive = ephemeralAlive;
    }

    /** 返回实例键。 */
    public InstanceKey key() {
        return key;
    }

    /** 返回实例 ID。 */
    public String instanceId() {
        return instanceId;
    }

    /** 返回持久性。 */
    public Durability durability() {
        return durability;
    }

    /** 返回收敛后的健康状态。 */
    public HealthStatus health() {
        return health;
    }

    /** 返回权重。 */
    public int weight() {
        return weight;
    }

    /** 返回是否启用。 */
    public boolean enabled() {
        return enabled;
    }

    /** 返回不可变 metadata 视图。 */
    public Map<String, String> metadata() {
        return metadata;
    }

    /** 返回协议类型。 */
    public String protocol() {
        return protocol;
    }

    /** 返回可用区。 */
    public String zone() {
        return zone;
    }

    /** 返回地域。 */
    public String region() {
        return region;
    }

    /** 返回版本号。 */
    public String version() {
        return version;
    }

    /** 返回实例所属集群。 */
    public String cluster() {
        return cluster;
    }

    /** 返回临时实例是否存活标记。 */
    public boolean ephemeralAlive() {
        return ephemeralAlive;
    }
}
