package com.meepio.middleware.weaver.server.admin.instance;

import com.meepio.middleware.weaver.server.admin.service.ServiceId;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 管理面单条实例视图（设计 §12.4 实例列表与实例详情）。
 *
 * <p>字段分为两组，调用方按 {@link #viewMode()} 区分：</p>
 * <ul>
 *   <li>业务合并视图字段：端点、实例 ID、持久/临时、健康状态、权重/启用、协议、可用区、地域、版本、
 *       元数据与 {@code (apRev, cpRev)}；</li>
 *   <li>内部调试字段：来源节点、AP epoch/seq、归属会话、健康 overlay 证据来源与探测版本、
 *       墓碑状态与删除原因。内部字段只允许 {@link InstanceViewMode#INTERNAL_DEBUG} 模式输出。</li>
 * </ul>
 *
 * <p>安全约束：本视图永不包含 {@code resumeToken}、内部 anchor 向量、幂等表等敏感数据。
 * 实例视图是不可变值对象，可安全跨线程输出到 JSON 编码线程。</p>
 *
 * @since 0.1.0
 */
public final class InstanceView {
    /** 所属服务标识。 */
    private final ServiceId service;
    /** 实例主机地址。 */
    private final String host;
    /** 实例端口。 */
    private final int port;
    /** 实例业务 ID。 */
    private final String instanceId;
    /** 来源接入节点 ID（CP-only 持久实例为空串）。 */
    private final String sourceNodeId;
    /** 来源接入节点 AP epoch（CP-only 持久实例为 0）。 */
    private final long epoch;
    /** 变更序号（CP-only 持久实例为 0）。 */
    private final long seq;
    /** 持久化类型名（PERSISTENT / EPHEMERAL，未知为空串）。 */
    private final String durability;
    /** 收敛后的健康状态名（HEALTHY / UNHEALTHY / UNKNOWN）。 */
    private final String health;
    /** 生效权重（合并视图由 CP 策略投影给出，内部视图为 0）。 */
    private final int weight;
    /** 是否启用（合并视图由 CP 启用位与服务策略共同决定）。 */
    private final boolean enabled;
    /** 是否存在存活 AP 临时实例（CP 持久实例可能同时存在 AP 临时注册）。 */
    private final boolean ephemeralAlive;
    /** 服务 AP 版本。 */
    private final long apRev;
    /** 服务 CP 投影版本。 */
    private final long cpRev;
    /** 归属会话 ID（仅展示标识，内部调试视图使用）。 */
    private final String sessionId;
    /** 实例元数据（不可变有序副本）。 */
    private final Map<String, String> metadata;
    /** 协议名（可为空串）。 */
    private final String protocol;
    /** 可用区（可为空串）。 */
    private final String zone;
    /** 地域（可为空串）。 */
    private final String region;
    /** 版本号（可为空串）。 */
    private final String version;
    /** 实例所属集群（实例属性，非空；不等于服务键维度）。 */
    private final String cluster;
    /** 最新健康 overlay 的产出探测节点 ID（无 overlay 或合并视图为空串）。 */
    private final String healthSourceNodeId;
    /** 最新健康 overlay 的探测 epoch（无 overlay 为 0）。 */
    private final long healthProbeEpoch;
    /** 最新健康 overlay 的探测 seq（无 overlay 为 0）。 */
    private final long healthProbeSeq;
    /** 实例创建时间（注入时钟毫秒；CP-only 持久实例为 0）。 */
    private final long createdAtMs;
    /** 是否墓碑（合并视图恒为 false）。 */
    private final boolean deleted;
    /** 删除原因名（非墓碑为空串）。 */
    private final String deleteReason;
    /** 本视图的模式名。 */
    private final String viewMode;
    /** 视图采集时间（注入时钟毫秒）。 */
    private final long capturedAtMs;

    private InstanceView(Builder builder) {
        this.service = Objects.requireNonNull(builder.service, "service");
        this.host = requireText(builder.host, "host");
        this.port = builder.port;
        this.instanceId = nullToEmpty(builder.instanceId);
        this.sourceNodeId = nullToEmpty(builder.sourceNodeId);
        this.epoch = builder.epoch;
        this.seq = builder.seq;
        this.durability = nullToEmpty(builder.durability);
        this.health = requireText(builder.health, "health");
        this.weight = builder.weight;
        this.enabled = builder.enabled;
        this.ephemeralAlive = builder.ephemeralAlive;
        this.apRev = builder.apRev;
        this.cpRev = builder.cpRev;
        this.sessionId = nullToEmpty(builder.sessionId);
        this.metadata = Collections.unmodifiableMap(new TreeMap<String, String>(builder.metadata));
        this.protocol = nullToEmpty(builder.protocol);
        this.zone = nullToEmpty(builder.zone);
        this.region = nullToEmpty(builder.region);
        this.version = nullToEmpty(builder.version);
        this.cluster = nullToEmpty(builder.cluster);
        this.healthSourceNodeId = nullToEmpty(builder.healthSourceNodeId);
        this.healthProbeEpoch = builder.healthProbeEpoch;
        this.healthProbeSeq = builder.healthProbeSeq;
        this.createdAtMs = builder.createdAtMs;
        this.deleted = builder.deleted;
        this.deleteReason = nullToEmpty(builder.deleteReason);
        this.viewMode = requireText(builder.viewMode, "viewMode");
        this.capturedAtMs = builder.capturedAtMs;
    }

    /** 校验必填文本：null 或空白立即失败，防止输出无法定位实例的脏视图。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    /** 把 null 归一化为空串，便于 JSON 输出稳定字段集合。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** @return 实例视图构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 所属服务 */
    public ServiceId service() {
        return service;
    }

    /** @return 主机地址 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /** @return 实例业务 ID */
    public String instanceId() {
        return instanceId;
    }

    /** @return 来源接入节点 ID */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** @return 来源接入节点 AP epoch */
    public long epoch() {
        return epoch;
    }

    /** @return 变更序号 */
    public long seq() {
        return seq;
    }

    /** @return 持久化类型名 */
    public String durability() {
        return durability;
    }

    /** @return 健康状态名 */
    public String health() {
        return health;
    }

    /** @return 生效权重 */
    public int weight() {
        return weight;
    }

    /** @return 是否启用 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 是否存在存活临时实例 */
    public boolean ephemeralAlive() {
        return ephemeralAlive;
    }

    /** @return 服务 AP 版本 */
    public long apRev() {
        return apRev;
    }

    /** @return 服务 CP 投影版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 归属会话 ID */
    public String sessionId() {
        return sessionId;
    }

    /** @return 实例元数据（不可变） */
    public Map<String, String> metadata() {
        return metadata;
    }

    /** @return 协议名 */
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

    /** @return 版本号 */
    public String version() {
        return version;
    }

    /** @return 实例所属集群 */
    public String cluster() {
        return cluster;
    }

    /** @return 健康 overlay 探测节点 ID */
    public String healthSourceNodeId() {
        return healthSourceNodeId;
    }

    /** @return 健康 overlay 探测 epoch */
    public long healthProbeEpoch() {
        return healthProbeEpoch;
    }

    /** @return 健康 overlay 探测 seq */
    public long healthProbeSeq() {
        return healthProbeSeq;
    }

    /** @return 创建时间（毫秒） */
    public long createdAtMs() {
        return createdAtMs;
    }

    /** @return 是否墓碑 */
    public boolean deleted() {
        return deleted;
    }

    /** @return 删除原因名 */
    public String deleteReason() {
        return deleteReason;
    }

    /** @return 视图模式名 */
    public String viewMode() {
        return viewMode;
    }

    /** @return 视图采集时间（毫秒） */
    public long capturedAtMs() {
        return capturedAtMs;
    }

    /**
     * 实例视图构造器：所有字段显式设置，默认空串/0/false。
     */
    public static final class Builder {
        /** 所属服务。 */
        private ServiceId service;
        /** 主机地址。 */
        private String host;
        /** 端口。 */
        private int port;
        /** 实例业务 ID。 */
        private String instanceId = "";
        /** 来源接入节点 ID。 */
        private String sourceNodeId = "";
        /** 来源 AP epoch。 */
        private long epoch;
        /** 变更序号。 */
        private long seq;
        /** 持久化类型名。 */
        private String durability = "";
        /** 健康状态名。 */
        private String health = "HEALTHY";
        /** 生效权重。 */
        private int weight;
        /** 是否启用。 */
        private boolean enabled = true;
        /** 是否有存活临时实例。 */
        private boolean ephemeralAlive;
        /** 服务 AP 版本。 */
        private long apRev;
        /** 服务 CP 版本。 */
        private long cpRev;
        /** 归属会话 ID。 */
        private String sessionId = "";
        /** 实例元数据。 */
        private Map<String, String> metadata = Collections.emptyMap();
        /** 协议名。 */
        private String protocol = "";
        /** 可用区。 */
        private String zone = "";
        /** 地域。 */
        private String region = "";
        /** 版本号。 */
        private String version = "";
        /** 实例所属集群。 */
        private String cluster = "";
        /** 健康探测节点 ID。 */
        private String healthSourceNodeId = "";
        /** 健康探测 epoch。 */
        private long healthProbeEpoch;
        /** 健康探测 seq。 */
        private long healthProbeSeq;
        /** 创建时间。 */
        private long createdAtMs;
        /** 是否墓碑。 */
        private boolean deleted;
        /** 删除原因名。 */
        private String deleteReason = "";
        /** 视图模式名。 */
        private String viewMode = InstanceViewMode.CLIENT_MERGED.name();
        /** 采集时间。 */
        private long capturedAtMs;

        private Builder() {
        }

        /** 设置所属服务。 */
        public Builder service(ServiceId service) { this.service = service; return this; }
        /** 设置主机地址。 */
        public Builder host(String host) { this.host = host; return this; }
        /** 设置端口。 */
        public Builder port(int port) { this.port = port; return this; }
        /** 设置实例业务 ID。 */
        public Builder instanceId(String instanceId) { this.instanceId = instanceId; return this; }
        /** 设置来源接入节点 ID。 */
        public Builder sourceNodeId(String sourceNodeId) { this.sourceNodeId = sourceNodeId; return this; }
        /** 设置来源 AP epoch。 */
        public Builder epoch(long epoch) { this.epoch = epoch; return this; }
        /** 设置变更序号。 */
        public Builder seq(long seq) { this.seq = seq; return this; }
        /** 设置持久化类型名。 */
        public Builder durability(String durability) { this.durability = durability; return this; }
        /** 设置健康状态名。 */
        public Builder health(String health) { this.health = health; return this; }
        /** 设置生效权重。 */
        public Builder weight(int weight) { this.weight = weight; return this; }
        /** 设置是否启用。 */
        public Builder enabled(boolean enabled) { this.enabled = enabled; return this; }
        /** 设置是否存在存活临时实例。 */
        public Builder ephemeralAlive(boolean ephemeralAlive) { this.ephemeralAlive = ephemeralAlive; return this; }
        /** 设置服务 AP 版本。 */
        public Builder apRev(long apRev) { this.apRev = apRev; return this; }
        /** 设置服务 CP 版本。 */
        public Builder cpRev(long cpRev) { this.cpRev = cpRev; return this; }
        /** 设置归属会话 ID。 */
        public Builder sessionId(String sessionId) { this.sessionId = sessionId; return this; }
        /** 设置实例元数据。 */
        public Builder metadata(Map<String, String> metadata) {
            this.metadata = metadata == null ? Collections.<String, String>emptyMap() : metadata;
            return this;
        }
        /** 设置协议名。 */
        public Builder protocol(String protocol) { this.protocol = protocol; return this; }
        /** 设置可用区。 */
        public Builder zone(String zone) { this.zone = zone; return this; }
        /** 设置地域。 */
        public Builder region(String region) { this.region = region; return this; }
        /** 设置版本号。 */
        public Builder version(String version) { this.version = version; return this; }
        /** 设置实例所属集群。 */
        public Builder cluster(String cluster) { this.cluster = cluster; return this; }
        /** 设置健康 overlay 探测节点 ID。 */
        public Builder healthSourceNodeId(String healthSourceNodeId) { this.healthSourceNodeId = healthSourceNodeId; return this; }
        /** 设置健康 overlay 探测 epoch。 */
        public Builder healthProbeEpoch(long healthProbeEpoch) { this.healthProbeEpoch = healthProbeEpoch; return this; }
        /** 设置健康 overlay 探测 seq。 */
        public Builder healthProbeSeq(long healthProbeSeq) { this.healthProbeSeq = healthProbeSeq; return this; }
        /** 设置创建时间。 */
        public Builder createdAtMs(long createdAtMs) { this.createdAtMs = createdAtMs; return this; }
        /** 设置是否墓碑。 */
        public Builder deleted(boolean deleted) { this.deleted = deleted; return this; }
        /** 设置删除原因名。 */
        public Builder deleteReason(String deleteReason) { this.deleteReason = deleteReason; return this; }
        /** 设置视图模式名。 */
        public Builder viewMode(String viewMode) { this.viewMode = viewMode; return this; }
        /** 设置采集时间。 */
        public Builder capturedAtMs(long capturedAtMs) { this.capturedAtMs = capturedAtMs; return this; }

        /** @return 构建后的不可变实例视图 */
        public InstanceView build() {
            return new InstanceView(this);
        }
    }
}
