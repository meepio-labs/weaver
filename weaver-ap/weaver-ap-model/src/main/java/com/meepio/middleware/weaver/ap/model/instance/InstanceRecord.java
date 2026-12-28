package com.meepio.middleware.weaver.ap.model.instance;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * AP 实例记录（含墓碑），不可变。
 *
 * <p>字段分两类：</p>
 * <ul>
 *   <li>同步/归属元数据：{@code sourceNodeId}、{@code epoch}、{@code seq}、{@code sessionId}、
 *       {@code instanceId}，用于 origin 内有序同步与条件删除；</li>
 *   <li>业务/裁决数据：端点 key、元数据、协议/区域/版本、{@code eventVersion}（跨源 LWW）、
 *       {@code deleted}/{@code deleteReason}（墓碑）。</li>
 * </ul>
 *
 * <p>注意：心跳时间不入记录（心跳纯续租、不产生事件、不推进 apRev），
 * 以免心跳导致全量同步与推送放大。</p>
 */
public final class InstanceRecord {
    /** 实例自然键。 */
    private final InstanceKey key;
    /** 实例临时标识（{@code sourceNodeId:epoch:seq}），首次注册时分配。 */
    private final String instanceId;
    /** 归属的源 Discovery 节点 ID。 */
    private final String sourceNodeId;
    /** 源节点启动 epoch，与 sourceNodeId 一起标识一次源生命周期。 */
    private final long epoch;
    /** 源节点 origin 日志序号，仅在状态迁移时分配。 */
    private final long seq;
    /** 归属会话 ID，用于条件删除与归属校验。 */
    private final String sessionId;
    /** 实例持久化属性；临时实例只走 AP 会话注册。 */
    private final Durability durability;
    /** 实例元数据（按 key 排序的不可变 map）。 */
    private final Map<String, String> metadata;
    /** 协议（http/grpc 等），空值归一化为 ""。 */
    private final String protocol;
    /** 可用区，空值归一化为 ""。 */
    private final String zone;
    /** 地域，空值归一化为 ""。 */
    private final String region;
    /** 实例版本，空值归一化为 ""。 */
    private final String version;
    /** 实例所属集群，必填非空（实例属性，不参与服务键）。 */
    private final String cluster;
    /** 跨源 LWW 裁决版本。 */
    private final EventVersion eventVersion;
    /** 首次注册时间（毫秒），之后元数据更新保持原值。 */
    private final long createdAtMs;
    /** 是否已删除（墓碑标记）。 */
    private final boolean deleted;
    /** 删除原因；非墓碑时为 {@link DeleteReason#NONE}。 */
    private final DeleteReason deleteReason;

    private InstanceRecord(InstanceKey key, String instanceId, String sourceNodeId, long epoch, long seq,
                           String sessionId, Durability durability, Map<String, String> metadata, String protocol,
                           String zone, String region, String version, String cluster, EventVersion eventVersion,
                           long createdAtMs, boolean deleted, DeleteReason deleteReason) {
        // 必填标识与版本做非空校验，其余字符串字段统一空值归一化。
        this.key = Objects.requireNonNull(key, "key");
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId");
        this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        this.epoch = epoch;
        this.seq = seq;
        this.sessionId = sessionId == null ? "" : sessionId;
        this.durability = Objects.requireNonNull(durability, "durability");
        this.metadata = immutableSorted(metadata);
        this.protocol = nullToEmpty(protocol);
        this.zone = nullToEmpty(zone);
        this.region = nullToEmpty(region);
        this.version = nullToEmpty(version);
        if (cluster == null || cluster.isEmpty()) {
            throw new IllegalArgumentException("cluster must not be empty");
        }
        this.cluster = cluster;
        this.eventVersion = Objects.requireNonNull(eventVersion, "eventVersion");
        this.createdAtMs = createdAtMs;
        this.deleted = deleted;
        this.deleteReason = deleteReason == null ? DeleteReason.NONE : deleteReason;
    }

    /**
     * 创建新注册的实例记录。
     *
     * @param key          实例键
     * @param instanceId   实例临时标识
     * @param sourceNodeId 源节点 ID
     * @param epoch        源节点 epoch
     * @param seq          分配的 origin 序号
     * @param sessionId    归属会话
     * @param registration 注册内容
     * @param eventVersion 事件 LWW 版本
     * @param createdAtMs  创建时间（毫秒）
     * @return 新建的活记录（非墓碑）
     */
    public static InstanceRecord registered(InstanceKey key, String instanceId, String sourceNodeId, long epoch,
                                             long seq, String sessionId, InstanceRegistration registration,
                                             EventVersion eventVersion, long createdAtMs) {
        return new InstanceRecord(key, instanceId, sourceNodeId, epoch, seq, sessionId, Durability.EPHEMERAL,
                registration.metadata(), registration.protocol(), registration.zone(), registration.region(),
                registration.version(), registration.cluster(), eventVersion, createdAtMs, false, DeleteReason.NONE);
    }

    /**
     * 从传输层（内部 AP 快照 / 集群变更事件）完整恢复一条实例记录。
     * <p>
     * 与 {@link #registered} / {@link #metadataUpdated} 只覆盖本地写语义不同，本工厂方法用于
     * 解码对端发来的记录：必须原样保留来源节点、epoch、seq、sessionId、持久化属性、墓碑标记与
     * 删除原因，否则接收端的 anchor、条件删除、LWW 裁决和墓碑清理都会出现语义偏差。
     *
     * @param key          实例自然键
     * @param instanceId   实例临时标识（{@code sourceNodeId:epoch:seq}）
     * @param sourceNodeId 归属源节点 ID
     * @param epoch        源节点 epoch
     * @param seq          源 origin 日志序号
     * @param sessionId    归属会话 ID，可为 null（归一化为空串）
     * @param durability   持久化属性
     * @param metadata     实例元数据，可为 null
     * @param protocol     协议，可为 null
     * @param zone         可用区，可为 null
     * @param region       地域，可为 null
     * @param version      实例版本，可为 null
     * @param cluster      实例所属集群，必填非空
     * @param eventVersion 该记录的 LWW 事件版本
     * @param createdAtMs  首次注册时间（毫秒）
     * @param deleted      是否墓碑
     * @param deleteReason 删除原因；非墓碑时传 {@link DeleteReason#NONE} 或 null
     * @return 恢复后的不可变实例记录
     */
    public static InstanceRecord restore(InstanceKey key, String instanceId, String sourceNodeId, long epoch,
                                         long seq, String sessionId, Durability durability,
                                         Map<String, String> metadata, String protocol, String zone,
                                         String region, String version, String cluster, EventVersion eventVersion,
                                         long createdAtMs, boolean deleted, DeleteReason deleteReason) {
        return new InstanceRecord(key, instanceId, sourceNodeId, epoch, seq, sessionId, durability, metadata,
                protocol, zone, region, version, cluster, eventVersion, createdAtMs, deleted, deleteReason);
    }

    /**
     * 生成元数据更新后的新记录：保留实例 ID、创建时间、归属关系，替换内容与版本。
     *
     * @param newSeq          新分配的 origin 序号
     * @param newEventVersion 新 LWW 版本
     * @param registration    新注册内容
     * @return 更新后的活记录
     */
    public InstanceRecord metadataUpdated(long newSeq, EventVersion newEventVersion, InstanceRegistration registration) {
        return new InstanceRecord(key, instanceId, sourceNodeId, epoch, newSeq, sessionId, durability,
                registration.metadata(), registration.protocol(), registration.zone(), registration.region(),
                registration.version(), registration.cluster(), newEventVersion, createdAtMs, false, DeleteReason.NONE);
    }

    /**
     * 转为墓碑记录：保留原业务字段与归属信息，标记 deleted 与删除原因。
     *
     * @param newSeq        删除事件分配的新 origin 序号
     * @param deleteVersion 删除事件的 LWW 版本（墓碑标志应为 true）
     * @param reason        删除原因
     * @return 墓碑记录
     */
    public InstanceRecord asTombstone(long newSeq, EventVersion deleteVersion, DeleteReason reason) {
        return new InstanceRecord(key, instanceId, sourceNodeId, epoch, newSeq, sessionId, durability,
                metadata, protocol, zone, region, version, cluster, deleteVersion, createdAtMs, true, reason);
    }

    /**
     * 复制记录并替换来源归属字段，用于远端变更构造或快照采纳的测试场景。
     *
     * @param newSourceNodeId 新来源节点 ID
     * @param newEpoch        新 epoch
     * @param newSeq          新 seq
     * @param newSessionId    新会话 ID
     * @param newEventVersion 新 LWW 版本
     * @param newDeleted      新删除标记
     * @param newReason       新删除原因
     * @return 复制后的新记录
     */
    public InstanceRecord relocated(String newSourceNodeId, long newEpoch, long newSeq, String newSessionId,
                                    EventVersion newEventVersion, boolean newDeleted, DeleteReason newReason) {
        return new InstanceRecord(key, instanceId, newSourceNodeId, newEpoch, newSeq, newSessionId, durability,
                metadata, protocol, zone, region, version, cluster, newEventVersion, createdAtMs, newDeleted, newReason);
    }

    /** @return 实例自然键 */
    public InstanceKey key() {
        return key;
    }

    /** @return 实例临时标识 */
    public String instanceId() {
        return instanceId;
    }

    /** @return 归属源节点 ID */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** @return 源节点 epoch */
    public long epoch() {
        return epoch;
    }

    /** @return origin 日志序号 */
    public long seq() {
        return seq;
    }

    /** @return 归属会话 ID */
    public String sessionId() {
        return sessionId;
    }

    /** @return 持久化属性 */
    public Durability durability() {
        return durability;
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

    /** @return LWW 事件版本 */
    public EventVersion eventVersion() {
        return eventVersion;
    }

    /** @return 首次注册时间（毫秒） */
    public long createdAtMs() {
        return createdAtMs;
    }

    /** @return 是否墓碑 */
    public boolean deleted() {
        return deleted;
    }

    /** @return 删除原因 */
    public DeleteReason deleteReason() {
        return deleteReason;
    }

    /**
     * 判断本次注册内容与现有记录是否完全一致（用于注册幂等：内容相同不分配 seq）。
     *
     * @param registration 新注册内容
     * @return 元数据/协议/zone/region/version 全部一致且记录为临时实例时返回 true
     */
    public boolean sameContent(InstanceRegistration registration) {
        // 持久实例的 AP 记录不应与临时注册内容混同，因此额外要求 durability == EPHEMERAL。
        return metadata.equals(registration.metadata()) && protocol.equals(registration.protocol())
                && zone.equals(registration.zone()) && region.equals(registration.region())
                && version.equals(registration.version()) && cluster.equals(registration.cluster())
                && durability == Durability.EPHEMERAL;
    }

    private static Map<String, String> immutableSorted(Map<String, String> input) {
        // TreeMap 保证序列化与摘要计算时元数据顺序稳定；不可变包装防止外部修改内部状态。
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (input != null) {
            copy.putAll(input);
        }
        return Collections.unmodifiableMap(copy);
    }

    /** null 字符串归一化为 ""，避免业务侧到处判空。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
