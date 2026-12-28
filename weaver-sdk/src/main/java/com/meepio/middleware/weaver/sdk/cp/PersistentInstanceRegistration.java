package com.meepio.middleware.weaver.sdk.cp;

import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * CP 持久实例注册请求（SDK 不可变 DTO，用于 {@code WeaverClient.putPersistentInstance}）。
 *
 * <p>与 AP 临时实例不同：CP 持久实例的存在性、权重、元数据由 Weaver CP（Raft）权威管理，
 * 不随客户端会话心跳过期；必须显式调用 {@code deletePersistentInstance} 或通过服务端主动探测/
 * 运维操作移除。本类只描述目标实例状态，不携带 resourceVersion 等状态字段。</p>
 *
 * <p>字段约定：</p>
 * <ul>
 *   <li>{@code serviceKey}：namespace / group / serviceName 均必填（group 必须显式携带）；</li>
 *   <li>{@code cluster}：实例所属集群，必填非空（默认集群写 {@code default}）；cluster 是实例属性，
 *       不属于服务键；</li>
 *   <li>{@code host} / {@code port}：实例端点，port 范围 1..65535；</li>
 *   <li>{@code instanceId}：实例稳定标识，必填非空（用于 Weaver CP 模型与合并视图）；</li>
 *   <li>{@code weight}：非负整数；0 表示“未显式配置”，Weaver 视图回落到服务策略默认权重；</li>
 *   <li>{@code metadata}：业务元数据，构造时按 key 排序并做不可变拷贝。</li>
 * </ul>
 *
 * <p>线程安全：构造后不可变，可跨线程安全共享。</p>
 */
public final class PersistentInstanceRegistration {
    /** 服务键（namespace/group/serviceName 均非空）。 */
    private final ServiceKey serviceKey;
    /** 主机地址（非空）。 */
    private final String host;
    /** 端口（1..65535）。 */
    private final int port;
    /** 实例稳定标识（非空）。 */
    private final String instanceId;
    /** 是否启用；false 时保留在 CP 中但不参与业务路由。 */
    private final boolean enabled;
    /** 实例权重（非负；0 表示使用服务策略默认权重）。 */
    private final int weight;
    /** 有序不可变业务元数据。 */
    private final Map<String, String> metadata;
    /** 协议（native/grpc 等，空串表示未指定）。 */
    private final String protocol;
    /** 可用区（空串表示未指定）。 */
    private final String zone;
    /** 地域（空串表示未指定）。 */
    private final String region;
    /** 实例版本（空串表示未指定）。 */
    private final String version;
    /** 实例所属集群（必填非空）。 */
    private final String cluster;

    private PersistentInstanceRegistration(Builder builder) {
        SdkKeys.validateServiceKey(builder.serviceKey);
        this.serviceKey = builder.serviceKey;
        this.host = requireNonEmpty(trim(builder.host), "host");
        if (builder.port <= 0 || builder.port > 65535) {
            throw new IllegalArgumentException("port out of range: " + builder.port);
        }
        this.port = builder.port;
        this.instanceId = requireNonEmpty(trim(builder.instanceId), "instanceId");
        this.enabled = builder.enabled;
        if (builder.weight < 0) {
            throw new IllegalArgumentException("weight must be non-negative: " + builder.weight);
        }
        this.weight = builder.weight;
        this.metadata = immutableSorted(builder.metadata);
        this.protocol = nullToEmpty(builder.protocol);
        this.zone = nullToEmpty(builder.zone);
        this.region = nullToEmpty(builder.region);
        this.version = nullToEmpty(builder.version);
        this.cluster = requireNonEmpty(trim(builder.cluster), "cluster");
    }

    /**
     * 创建构造器。
     *
     * @return 新构造器；serviceKey / host / port / instanceId 未设置时 {@link Builder#build()} 抛异常
     */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 服务键 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 主机地址 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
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

    /** @return 不可变有序元数据 */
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

    /** @return 实例版本 */
    public String version() {
        return version;
    }

    /** @return 实例所属集群 */
    public String cluster() {
        return cluster;
    }

    /**
     * {@link PersistentInstanceRegistration} 可变构造器。
     *
     * <p>默认值：{@code enabled=true}、{@code weight=0}、metadata 空、protocol/zone/region/version 空串；
     * {@code cluster} 必填。</p>
     */
    public static final class Builder {
        /** 服务键（必填）。 */
        private ServiceKey serviceKey;
        /** 主机（必填）。 */
        private String host;
        /** 端口（必填，1..65535）。 */
        private int port;
        /** 实例稳定标识（必填）。 */
        private String instanceId;
        /** 是否启用，默认 true。 */
        private boolean enabled = true;
        /** 权重，默认 0（使用服务策略默认权重）。 */
        private int weight;
        /** 业务元数据，默认空。 */
        private Map<String, String> metadata = Collections.emptyMap();
        /** 协议，默认空串。 */
        private String protocol = "";
        /** 可用区，默认空串。 */
        private String zone = "";
        /** 地域，默认空串。 */
        private String region = "";
        /** 实例版本，默认空串。 */
        private String version = "";
        /** 实例所属集群（必填）。 */
        private String cluster;

        private Builder() {
        }

        /** 设置服务键（必填）。 */
        public Builder serviceKey(ServiceKey serviceKey) {
            this.serviceKey = serviceKey;
            return this;
        }

        /** 设置主机（必填）。 */
        public Builder host(String host) {
            this.host = host;
            return this;
        }

        /** 设置端口（必填，1..65535）。 */
        public Builder port(int port) {
            this.port = port;
            return this;
        }

        /** 设置实例稳定标识（必填）。 */
        public Builder instanceId(String instanceId) {
            this.instanceId = instanceId;
            return this;
        }

        /** 设置是否启用，默认 true。 */
        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        /** 设置权重（非负），默认 0。 */
        public Builder weight(int weight) {
            this.weight = weight;
            return this;
        }

        /** 设置业务元数据；null 视为空，构造时复制并排序。 */
        public Builder metadata(Map<String, String> metadata) {
            this.metadata = metadata == null ? Collections.<String, String>emptyMap() : metadata;
            return this;
        }

        /** 设置协议，默认空串。 */
        public Builder protocol(String protocol) {
            this.protocol = protocol;
            return this;
        }

        /** 设置可用区，默认空串。 */
        public Builder zone(String zone) {
            this.zone = zone;
            return this;
        }

        /** 设置地域，默认空串。 */
        public Builder region(String region) {
            this.region = region;
            return this;
        }

        /** 设置实例版本，默认空串。 */
        public Builder version(String version) {
            this.version = version;
            return this;
        }

        /** 设置实例所属集群（必填，如 default、blue、green）。 */
        public Builder cluster(String cluster) {
            this.cluster = cluster;
            return this;
        }

        /**
         * 校验并构造不可变注册请求。
         *
         * @return 不可变注册请求
         * @throws IllegalArgumentException 必填字段缺失、端口越界或权重为负时
         */
        public PersistentInstanceRegistration build() {
            return new PersistentInstanceRegistration(this);
        }
    }

    /** 按 key 排序并构造不可变 map；key 不允许为 null，value=null 归一化为空串。 */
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

    private static String trim(String value) {
        return value == null ? null : value.trim();
    }

    private static String requireNonEmpty(String value, String field) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
