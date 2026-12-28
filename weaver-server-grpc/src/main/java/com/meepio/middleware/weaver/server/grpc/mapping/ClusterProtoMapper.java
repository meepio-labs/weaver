package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 内部 AP 集群协议（{@code ClusterService}）的领域对象 ↔ proto 转换器。
 * <p>
 * 设计约束：
 * <ul>
 *   <li><b>协议层与领域层隔离</b>：同步状态机与成员模块只依赖领域模型，proto 生成类型只在
 *       本包与 transport/service 包出现；</li>
 *   <li><b>内部快照专属</b>：本转换器只处理 {@link InternalApSnapshot}（包含 anchor、墓碑、
 *       健康 overlay 等内部元数据），严禁用于客户端 {@code ClientServiceSnapshot}；</li>
 *   <li><b>字段严格校验</b>：解码时缺少必填字段抛 {@link IllegalArgumentException}，由
 *       gRPC 服务层统一转换为协议错误，避免半合法对象进入 AP 状态机；</li>
 *   <li><b>eventVersion 重建</b>：proto 的 {@code EventVersion} 只有物理时间与逻辑计数，
 *       来源节点从所属记录/事件/健康来源重建，墓碑标志由记录 {@code deleted} 或事件类型重建。</li>
 * </ul>
 */
public final class ClusterProtoMapper {
    /** 工具类，禁止实例化。 */
    private ClusterProtoMapper() {
    }

    // ---------------------------------------------------------------------
    // 通用枚举与版本
    // ---------------------------------------------------------------------

    /** 领域事件版本 → proto EventVersion（丢弃来源节点与墓碑位，由外围字段重建）。 */
    public static com.meepio.middleware.weaver.proto.EventVersion toProto(EventVersion version) {
        return com.meepio.middleware.weaver.proto.EventVersion.newBuilder()
                .setPhysicalMs(version.physicalMs())
                .setLogical((int) version.logical())
                .build();
    }

    /**
     * proto EventVersion → 领域事件版本。
     *
     * @param version       proto 版本
     * @param sourceNodeId  生成该版本的节点 ID（非空）
     * @param tombstone     是否墓碑版本
     * @return 领域事件版本
     */
    public static EventVersion fromProto(com.meepio.middleware.weaver.proto.EventVersion version,
                                         String sourceNodeId, boolean tombstone) {
        com.meepio.middleware.weaver.proto.EventVersion v = version == null
                ? com.meepio.middleware.weaver.proto.EventVersion.getDefaultInstance() : version;
        return EventVersion.of(v.getPhysicalMs(), v.getLogical(), sourceNodeId, tombstone);
    }

    /** 领域变更类型 → proto ChangeType 枚举。 */
    public static com.meepio.middleware.weaver.proto.ChangeType toProto(ChangeType type) {
        switch (type) {
            case REGISTER:
                return com.meepio.middleware.weaver.proto.ChangeType.REGISTER;
            case DEREGISTER:
                return com.meepio.middleware.weaver.proto.ChangeType.DEREGISTER;
            case METADATA_UPDATE:
                return com.meepio.middleware.weaver.proto.ChangeType.METADATA_UPDATE;
            case HEALTH_STATUS:
                return com.meepio.middleware.weaver.proto.ChangeType.HEALTH_STATUS;
            default:
                return com.meepio.middleware.weaver.proto.ChangeType.CHANGE_TYPE_UNSPECIFIED;
        }
    }

    /** proto ChangeType → 领域变更类型；未指定或未知值抛 IllegalArgumentException。 */
    public static ChangeType fromProto(com.meepio.middleware.weaver.proto.ChangeType type) {
        if (type == null) {
            throw new IllegalArgumentException("change_type is required");
        }
        switch (type) {
            case REGISTER:
                return ChangeType.REGISTER;
            case DEREGISTER:
                return ChangeType.DEREGISTER;
            case METADATA_UPDATE:
                return ChangeType.METADATA_UPDATE;
            case HEALTH_STATUS:
                return ChangeType.HEALTH_STATUS;
            default:
                throw new IllegalArgumentException("unsupported change_type: " + type);
        }
    }

    /** 领域删除原因 → proto DeleteReason 枚举（NONE 映射为 UNSPECIFIED）。 */
    public static com.meepio.middleware.weaver.proto.DeleteReason toProto(DeleteReason reason) {
        switch (reason) {
            case CLIENT_DEREGISTER:
                return com.meepio.middleware.weaver.proto.DeleteReason.CLIENT_DEREGISTER;
            case CLIENT_CLOSE:
                return com.meepio.middleware.weaver.proto.DeleteReason.CLIENT_CLOSE;
            case SESSION_GRACE_EXPIRED:
                return com.meepio.middleware.weaver.proto.DeleteReason.SESSION_GRACE_EXPIRED;
            case SESSION_TTL_EXPIRED:
                return com.meepio.middleware.weaver.proto.DeleteReason.SESSION_TTL_EXPIRED;
            case SOURCE_DOWN:
                return com.meepio.middleware.weaver.proto.DeleteReason.SOURCE_DOWN;
            case ADMIN:
                return com.meepio.middleware.weaver.proto.DeleteReason.ADMIN;
            case NONE:
            default:
                return com.meepio.middleware.weaver.proto.DeleteReason.DELETE_REASON_UNSPECIFIED;
        }
    }

    /** proto DeleteReason → 领域删除原因；UNSPECIFIED 归一到 NONE。 */
    public static DeleteReason fromProto(com.meepio.middleware.weaver.proto.DeleteReason reason) {
        if (reason == null) {
            return DeleteReason.NONE;
        }
        switch (reason) {
            case CLIENT_DEREGISTER:
                return DeleteReason.CLIENT_DEREGISTER;
            case CLIENT_CLOSE:
                return DeleteReason.CLIENT_CLOSE;
            case SESSION_GRACE_EXPIRED:
                return DeleteReason.SESSION_GRACE_EXPIRED;
            case SESSION_TTL_EXPIRED:
                return DeleteReason.SESSION_TTL_EXPIRED;
            case SOURCE_DOWN:
                return DeleteReason.SOURCE_DOWN;
            case ADMIN:
                return DeleteReason.ADMIN;
            case DELETE_REASON_UNSPECIFIED:
            default:
                return DeleteReason.NONE;
        }
    }

    /** 领域持久化属性 → proto Durability。 */
    public static com.meepio.middleware.weaver.proto.Durability toProto(Durability durability) {
        switch (durability) {
            case EPHEMERAL:
                return com.meepio.middleware.weaver.proto.Durability.EPHEMERAL;
            case PERSISTENT:
                return com.meepio.middleware.weaver.proto.Durability.PERSISTENT;
            default:
                return com.meepio.middleware.weaver.proto.Durability.DURABILITY_UNSPECIFIED;
        }
    }

    /** proto Durability → 领域持久化属性；未指定值回退为 EPHEMERAL（AP 临时实例默认）。 */
    public static Durability fromProto(com.meepio.middleware.weaver.proto.Durability durability) {
        if (durability == com.meepio.middleware.weaver.proto.Durability.PERSISTENT) {
            return Durability.PERSISTENT;
        }
        return Durability.EPHEMERAL;
    }

    /** 领域健康状态 → proto HealthStatus。 */
    public static com.meepio.middleware.weaver.proto.HealthStatus toProto(HealthStatus status) {
        return ProtoConverter.toProto(status);
    }

    /** proto HealthStatus → 领域健康状态；未指定或未知值归一到 UNKNOWN。 */
    public static HealthStatus healthFromProto(com.meepio.middleware.weaver.proto.HealthStatus status) {
        if (status == null) {
            return HealthStatus.UNKNOWN;
        }
        switch (status) {
            case HEALTHY:
                return HealthStatus.HEALTHY;
            case UNHEALTHY:
                return HealthStatus.UNHEALTHY;
            case UNKNOWN:
            default:
                return HealthStatus.UNKNOWN;
        }
    }

    /** 领域成员状态 → proto MemberStatus。 */
    public static com.meepio.middleware.weaver.proto.MemberStatus toProto(MemberStatus status) {
        switch (status) {
            case ALIVE:
                return com.meepio.middleware.weaver.proto.MemberStatus.ALIVE;
            case SUSPECT:
                return com.meepio.middleware.weaver.proto.MemberStatus.SUSPECT;
            case DEAD:
                return com.meepio.middleware.weaver.proto.MemberStatus.DEAD;
            default:
                return com.meepio.middleware.weaver.proto.MemberStatus.MEMBER_STATUS_UNSPECIFIED;
        }
    }

    /** proto MemberStatus → 领域成员状态；未指定或未知值归一到 SUSPECT（保守不当作 ALIVE）。 */
    public static MemberStatus memberStatusFromProto(com.meepio.middleware.weaver.proto.MemberStatus status) {
        if (status == null) {
            return MemberStatus.SUSPECT;
        }
        switch (status) {
            case ALIVE:
                return MemberStatus.ALIVE;
            case SUSPECT:
                return MemberStatus.SUSPECT;
            case DEAD:
                return MemberStatus.DEAD;
            default:
                return MemberStatus.SUSPECT;
        }
    }

    // ---------------------------------------------------------------------
    // 实例记录 / 变更事件
    // ---------------------------------------------------------------------

    /** 领域实例记录（含墓碑） → proto InstanceRecord。 */
    public static com.meepio.middleware.weaver.proto.InstanceRecord toProto(InstanceRecord record) {
        com.meepio.middleware.weaver.proto.InstanceRecord.Builder builder =
                com.meepio.middleware.weaver.proto.InstanceRecord.newBuilder()
                        .setKey(ProtoConverter.toProto(record.key()))
                        .setInstanceId(record.instanceId())
                        .setSourceNodeId(record.sourceNodeId())
                        .setEpoch(record.epoch())
                        .setSeq(record.seq())
                        .setSessionId(record.sessionId())
                        .setDurability(toProto(record.durability()))
                        .putAllMetadata(record.metadata())
                        .setProtocol(record.protocol())
                        .setZone(record.zone())
                        .setRegion(record.region())
                        .setVersion(record.version())
                        .setCluster(record.cluster())
                        .setEventVersion(toProto(record.eventVersion()))
                        .setCreatedAtMs(record.createdAtMs())
                        .setDeleteReason(toProto(record.deleteReason()));
        if (record.deleted()) {
            // 墓碑记录把删除版本单独落入 delete_version，供旧版本兼容与排障读取。
            builder.setDeleteVersion(toProto(record.eventVersion()));
        }
        return builder.build();
    }

    /**
     * proto InstanceRecord → 领域实例记录。
     *
     * @param record  proto 记录
     * @param deleted 是否墓碑（proto InstanceRecord 没有 deleted 字段，由 RecordEntry.tombstone
     *                或 ChangeEvent 的 DEREGISTER 类型重建）
     * @return 领域记录
     */
    public static InstanceRecord instanceRecordFromProto(com.meepio.middleware.weaver.proto.InstanceRecord record,
                                                         boolean deleted) {
        if (record == null) {
            throw new IllegalArgumentException("instance record is required");
        }
        InstanceKey key = ProtoConverter.fromProto(record.getKey());
        String sourceNodeId = requireNonEmpty(record.getSourceNodeId(), "source_node_id");
        String instanceId = record.getInstanceId().isEmpty()
                ? sourceNodeId + ":" + record.getEpoch() + ":" + record.getSeq()
                : record.getInstanceId();
        EventVersion eventVersion = fromProto(record.getEventVersion(), sourceNodeId, deleted);
        Map<String, String> metadata = new LinkedHashMap<String, String>(record.getMetadataMap());
        return InstanceRecord.restore(key, instanceId, sourceNodeId, record.getEpoch(), record.getSeq(),
                record.getSessionId(), fromProto(record.getDurability()), metadata, record.getProtocol(),
                record.getZone(), record.getRegion(), record.getVersion(), record.getCluster(), eventVersion,
                record.getCreatedAtMs(), deleted, fromProto(record.getDeleteReason()));
    }

    /** 领域变更事件 → proto ChangeEvent。 */
    public static com.meepio.middleware.weaver.proto.ChangeEvent toProto(ChangeEvent event) {
        com.meepio.middleware.weaver.proto.ChangeEvent.Builder builder =
                com.meepio.middleware.weaver.proto.ChangeEvent.newBuilder()
                        .setSourceNodeId(event.sourceNodeId())
                        .setEpoch(event.epoch())
                        .setSeq(event.seq())
                        .setChangeType(toProto(event.changeType()))
                        .setKey(ProtoConverter.toProto(event.instanceKey()))
                        .setEventVersion(toProto(event.eventVersion()))
                        .setCreatedAtMs(event.createdAtMs());
        if (event.record() != null) {
            builder.setRecord(toProto(event.record()))
                    .setDeleteReason(toProto(event.record().deleteReason()))
                    .setSessionId(event.record().sessionId());
        }
        if (event.health() != null) {
            builder.setHealth(toProto(event.health().status()));
        }
        return builder.build();
    }

    /** proto ChangeEvent → 领域变更事件；健康与实例负载按 change_type 分派重建。 */
    public static ChangeEvent changeEventFromProto(com.meepio.middleware.weaver.proto.ChangeEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("change event is required");
        }
        String sourceNodeId = requireNonEmpty(event.getSourceNodeId(), "source_node_id");
        ChangeType changeType = fromProto(event.getChangeType());
        InstanceKey key = ProtoConverter.fromProto(event.getKey());
        if (changeType == ChangeType.HEALTH_STATUS) {
            HealthStatus status = healthFromProto(event.getHealth());
            com.meepio.middleware.weaver.proto.EventVersion protoVersion = event.getEventVersion();
            Hlc hlc = Hlc.of(protoVersion.getPhysicalMs(), protoVersion.getLogical(), sourceNodeId);
            HealthRecord health = HealthRecord.of(key, sourceNodeId, status, hlc, event.getEpoch(), event.getSeq());
            return ChangeEvent.forHealth(sourceNodeId, event.getEpoch(), event.getSeq(), health);
        }
        boolean deleted = changeType == ChangeType.DEREGISTER;
        InstanceRecord record;
        if (event.hasRecord()) {
            record = instanceRecordFromProto(event.getRecord(), deleted);
        } else {
            // 防御分支：事件未携带完整记录时，用事件头字段重建最小墓碑/记录，避免整批同步中断。
            EventVersion version = fromProto(event.getEventVersion(), sourceNodeId, deleted);
            DeleteReason reason = fromProto(event.getDeleteReason());
            record = InstanceRecord.restore(key, sourceNodeId + ":" + event.getEpoch() + ":" + event.getSeq(),
                    sourceNodeId, event.getEpoch(), event.getSeq(), event.getSessionId(), Durability.EPHEMERAL,
                    Collections.<String, String>emptyMap(), "", "", "", "", InstanceRegistration.DEFAULT_CLUSTER, version,
                    event.getCreatedAtMs(), deleted, reason);
        }
        return ChangeEvent.forRecord(sourceNodeId, event.getEpoch(), event.getSeq(), changeType, record);
    }

    // ---------------------------------------------------------------------
    // 外部锚点 / 内部快照
    // ---------------------------------------------------------------------

    /** 领域源锚点 → proto SourceAnchor。 */
    public static com.meepio.middleware.weaver.proto.SourceAnchor toProto(SourceAnchor anchor) {
        return com.meepio.middleware.weaver.proto.SourceAnchor.newBuilder()
                .setSourceNodeId(anchor.sourceNodeId())
                .setEpoch(anchor.epoch())
                .setAppliedSeq(anchor.appliedSeq())
                .setPrunedThroughSeq(anchor.prunedThroughSeq())
                .build();
    }

    /** proto SourceAnchor → 领域源锚点。 */
    public static SourceAnchor sourceAnchorFromProto(com.meepio.middleware.weaver.proto.SourceAnchor anchor) {
        if (anchor == null) {
            throw new IllegalArgumentException("source anchor is required");
        }
        return new SourceAnchor(anchor.getSourceNodeId(), anchor.getEpoch(), anchor.getAppliedSeq(),
                anchor.getPrunedThroughSeq());
    }

    /**
     * 领域内部 AP 快照 → proto InternalApSnapshot。
     * <p>
     * 顶层 {@code pruned_through_seq} 取所有 anchor 截断水位的最大值，作为统一诊断水位；
     * 每个 source 自己的精确水位仍保存在其 {@code SourceAnchor} 中供安装时使用。
     */
    public static com.meepio.middleware.weaver.proto.InternalApSnapshot toProto(InternalApSnapshot snapshot) {
        com.meepio.middleware.weaver.proto.InternalApSnapshot.Builder builder =
                com.meepio.middleware.weaver.proto.InternalApSnapshot.newBuilder()
                        .setServiceKey(ProtoConverter.toProto(snapshot.serviceKey()))
                        .setCapturedAtMs(snapshot.capturedAtMs());
        long maxPruned = 0L;
        for (Map.Entry<String, SourceAnchor> entry : snapshot.anchors().entries()) {
            SourceAnchor anchor = entry.getValue();
            builder.addAnchors(toProto(anchor));
            if (anchor.prunedThroughSeq() > maxPruned) {
                maxPruned = anchor.prunedThroughSeq();
            }
        }
        for (Map.Entry<InstanceKey, InstanceRecord> entry : snapshot.records().entries()) {
            builder.addRecords(toRecordEntry(entry.getValue()));
        }
        for (Map.Entry<HealthKey, HealthRecord> entry : snapshot.health().entries()) {
            builder.addHealth(toHealthEntry(entry.getValue()));
        }
        builder.setPrunedThroughSeq(maxPruned);
        return builder.build();
    }

    /** 领域快照记录 → proto RecordEntry（tombstone 与版本字段保持自描述）。 */
    private static com.meepio.middleware.weaver.proto.RecordEntry toRecordEntry(InstanceRecord record) {
        return com.meepio.middleware.weaver.proto.RecordEntry.newBuilder()
                .setSourceNodeId(record.sourceNodeId())
                .setEpoch(record.epoch())
                .setSeq(record.seq())
                .setKey(ProtoConverter.toProto(record.key()))
                .setTombstone(record.deleted())
                .setDeleteReason(toProto(record.deleteReason()))
                .setVersion(toProto(record.eventVersion()))
                .setRecord(toProto(record))
                .setLogTimeMs(record.createdAtMs())
                .build();
    }

    /** 领域健康 overlay → proto HealthEntry（source_node_id 即 healthSourceNodeId）。 */
    private static com.meepio.middleware.weaver.proto.HealthEntry toHealthEntry(HealthRecord record) {
        return com.meepio.middleware.weaver.proto.HealthEntry.newBuilder()
                .setSourceNodeId(record.healthSourceNodeId())
                .setEpoch(record.probeEpoch())
                .setSeq(record.probeSeq())
                .setKey(ProtoConverter.toProto(record.instanceKey()))
                .setStatus(toProto(record.status()))
                .setVersion(toProto(EventVersion.from(record.eventVersion(), false)))
                .build();
    }

    /**
     * proto InternalApSnapshot → 领域内部 AP 快照。
     * <p>
     * proto 内部快照不携带 {@code apRev}（安装时仅使用 anchor 与视图），解码后 AP 版本占位为 0；
     * 后续 {@code install*Snapshot} 会自行推进本地 apRev。
     */
    public static InternalApSnapshot internalSnapshotFromProto(
            com.meepio.middleware.weaver.proto.InternalApSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("internal snapshot is required");
        }
        ServiceKey serviceKey = ProtoConverter.fromProto(snapshot.getServiceKey());
        PersistentMap<InstanceKey, InstanceRecord> records = PersistentMap.empty();
        for (com.meepio.middleware.weaver.proto.RecordEntry entry : snapshot.getRecordsList()) {
            InstanceRecord record = recordEntryFromProto(entry);
            records = records.put(record.key(), record);
        }
        PersistentMap<HealthKey, HealthRecord> health = PersistentMap.empty();
        for (com.meepio.middleware.weaver.proto.HealthEntry entry : snapshot.getHealthList()) {
            HealthRecord record = healthEntryFromProto(entry);
            health = health.put(HealthKey.of(record.instanceKey(), record.healthSourceNodeId()), record);
        }
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.empty();
        for (com.meepio.middleware.weaver.proto.SourceAnchor anchor : snapshot.getAnchorsList()) {
            SourceAnchor domainAnchor = sourceAnchorFromProto(anchor);
            anchors = anchors.put(domainAnchor.sourceNodeId(), domainAnchor);
        }
        return new InternalApSnapshot(serviceKey, 0L, records, health, anchors, snapshot.getCapturedAtMs());
    }

    /** proto RecordEntry → 领域实例记录；优先使用内嵌完整记录，缺失时用条目头最小重建。 */
    private static InstanceRecord recordEntryFromProto(com.meepio.middleware.weaver.proto.RecordEntry entry) {
        if (entry == null) {
            throw new IllegalArgumentException("record entry is required");
        }
        if (entry.hasRecord()) {
            return instanceRecordFromProto(entry.getRecord(), entry.getTombstone());
        }
        String sourceNodeId = requireNonEmpty(entry.getSourceNodeId(), "record_entry.source_node_id");
        InstanceKey key = ProtoConverter.fromProto(entry.getKey());
        boolean deleted = entry.getTombstone();
        EventVersion version = fromProto(entry.getVersion(), sourceNodeId, deleted);
        DeleteReason reason = fromProto(entry.getDeleteReason());
        return InstanceRecord.restore(key, sourceNodeId + ":" + entry.getEpoch() + ":" + entry.getSeq(),
                sourceNodeId, entry.getEpoch(), entry.getSeq(), "", Durability.EPHEMERAL,
                Collections.<String, String>emptyMap(), "", "", "", "", InstanceRegistration.DEFAULT_CLUSTER, version,
                entry.getLogTimeMs(), deleted, reason);
    }

    /** proto HealthEntry → 领域健康记录；HLC 来源节点取 source_node_id。 */
    private static HealthRecord healthEntryFromProto(com.meepio.middleware.weaver.proto.HealthEntry entry) {
        if (entry == null) {
            throw new IllegalArgumentException("health entry is required");
        }
        String sourceNodeId = requireNonEmpty(entry.getSourceNodeId(), "health_entry.source_node_id");
        InstanceKey key = ProtoConverter.fromProto(entry.getKey());
        com.meepio.middleware.weaver.proto.EventVersion version = entry.getVersion();
        Hlc hlc = Hlc.of(version.getPhysicalMs(), version.getLogical(), sourceNodeId);
        return HealthRecord.of(key, sourceNodeId, healthFromProto(entry.getStatus()), hlc,
                entry.getEpoch(), entry.getSeq());
    }

    // ---------------------------------------------------------------------
    // 同步批次 / epoch 通告 / 摘要
    // ---------------------------------------------------------------------

    /** 领域同步批次 → proto ChangeBatch。 */
    public static com.meepio.middleware.weaver.proto.ChangeBatch toProto(SyncBatch batch) {
        com.meepio.middleware.weaver.proto.ChangeBatch.Builder builder =
                com.meepio.middleware.weaver.proto.ChangeBatch.newBuilder()
                        .setSourceNodeId(batch.sourceNodeId())
                        .setEpoch(batch.epoch())
                        .setServiceKey(ProtoConverter.toProto(batch.serviceKey()))
                        .setTruncated(batch.truncated())
                        .setOldestSeq(batch.oldestSeq())
                        .setLatestSeq(batch.latestSeq())
                        .setPrunedThroughSeq(batch.prunedThroughSeq());
        for (ChangeEvent event : batch.events()) {
            builder.addEvents(toProto(event));
        }
        return builder.build();
    }

    /** proto ChangeBatch → 领域同步批次。 */
    public static SyncBatch syncBatchFromProto(com.meepio.middleware.weaver.proto.ChangeBatch batch) {
        if (batch == null) {
            throw new IllegalArgumentException("change batch is required");
        }
        String sourceNodeId = requireNonEmpty(batch.getSourceNodeId(), "change_batch.source_node_id");
        ServiceKey serviceKey = ProtoConverter.fromProto(batch.getServiceKey());
        List<ChangeEvent> events = new ArrayList<ChangeEvent>(batch.getEventsCount());
        for (com.meepio.middleware.weaver.proto.ChangeEvent event : batch.getEventsList()) {
            events.add(changeEventFromProto(event));
        }
        return new SyncBatch(sourceNodeId, batch.getEpoch(), serviceKey, events, batch.getTruncated(),
                batch.getOldestSeq(), batch.getLatestSeq(), batch.getPrunedThroughSeq());
    }

    /** 领域 epoch 通告 → proto EpochAnnounce。 */
    public static com.meepio.middleware.weaver.proto.EpochAnnounce toProto(EpochAnnouncement announcement) {
        return com.meepio.middleware.weaver.proto.EpochAnnounce.newBuilder()
                .setNodeId(announcement.nodeId())
                .setApEpoch(announcement.apEpoch())
                .setUpEpoch(announcement.upEpoch())
                .setStartedAtMs(announcement.startedAtMs())
                .build();
    }

    /** proto EpochAnnounce → 领域 epoch 通告。 */
    public static EpochAnnouncement epochAnnouncementFromProto(
            com.meepio.middleware.weaver.proto.EpochAnnounce announce) {
        if (announce == null) {
            throw new IllegalArgumentException("epoch_announce is required");
        }
        return new EpochAnnouncement(requireNonEmpty(announce.getNodeId(), "epoch_announce.node_id"),
                announce.getApEpoch(), announce.getUpEpoch(), announce.getStartedAtMs());
    }

    /** 领域 epoch 通告确认 → proto AnnounceEpochResponse。 */
    public static com.meepio.middleware.weaver.proto.AnnounceEpochResponse toProto(EpochAnnounceAck ack) {
        return com.meepio.middleware.weaver.proto.AnnounceEpochResponse.newBuilder()
                .setAccepted(ack.accepted())
                .setRecordedEpoch(ack.recordedEpoch())
                .setCode(GrpcErrorMapper.toProto(ack.code()))
                .setMessage(ack.message())
                .build();
    }

    /** proto AnnounceEpochResponse → 领域 epoch 通告确认。 */
    public static EpochAnnounceAck epochAnnounceAckFromProto(
            com.meepio.middleware.weaver.proto.AnnounceEpochResponse response) {
        if (response == null) {
            throw new IllegalArgumentException("announce epoch response is required");
        }
        return new EpochAnnounceAck(response.getAccepted(), response.getRecordedEpoch(),
                responseCode(response.getCode()), response.getMessage());
    }

    /** 领域摘要结果 → proto ServiceDigestResponse。 */
    public static com.meepio.middleware.weaver.proto.ServiceDigestResponse toProto(ServiceDigestResult result) {
        com.meepio.middleware.weaver.proto.ServiceDigestResponse.Builder builder =
                com.meepio.middleware.weaver.proto.ServiceDigestResponse.newBuilder()
                        .setServiceKey(ProtoConverter.toProto(result.serviceKey()))
                        .setDigest(result.digest())
                        .setApRev(result.apRev())
                        .setCpRev(result.cpRev())
                        .setCode(GrpcErrorMapper.toProto(result.code()))
                        .setMessage(result.message())
                        .setPrunedThroughSeq(result.prunedThroughSeq());
        for (Map.Entry<String, SourceAnchor> entry : result.anchors().entrySet()) {
            builder.addAnchors(toProto(entry.getValue()));
        }
        return builder.build();
    }

    /** proto ServiceDigestResponse → 领域摘要结果；UNSPECIFIED 视为 OK 以兼容旧帧。 */
    public static ServiceDigestResult serviceDigestResultFromProto(
            com.meepio.middleware.weaver.proto.ServiceDigestResponse response) {
        if (response == null) {
            throw new IllegalArgumentException("service digest response is required");
        }
        ServiceKey serviceKey = ProtoConverter.fromProto(response.getServiceKey());
        Map<String, SourceAnchor> anchors = new LinkedHashMap<String, SourceAnchor>();
        for (com.meepio.middleware.weaver.proto.SourceAnchor anchor : response.getAnchorsList()) {
            SourceAnchor domainAnchor = sourceAnchorFromProto(anchor);
            anchors.put(domainAnchor.sourceNodeId(), domainAnchor);
        }
        ErrorCode code = responseCode(response.getCode());
        if (code != ErrorCode.OK) {
            return new ServiceDigestResult(serviceKey, response.getDigest(), response.getApRev(),
                    response.getCpRev(), anchors, response.getPrunedThroughSeq(), code, response.getMessage());
        }
        return new ServiceDigestResult(serviceKey, response.getDigest(), response.getApRev(), response.getCpRev(),
                anchors, response.getPrunedThroughSeq(), ErrorCode.OK, response.getMessage());
    }

    // ---------------------------------------------------------------------
    // SWIM 成员 / Gossip
    // ---------------------------------------------------------------------

    /** 领域成员状态 → proto MemberState。 */
    public static com.meepio.middleware.weaver.proto.MemberState toProto(MemberState state) {
        return com.meepio.middleware.weaver.proto.MemberState.newBuilder()
                .setNodeId(state.nodeId())
                .setHost(state.host())
                .setPort(state.port())
                .setUpEpoch(state.upEpoch())
                .setIncarnation(state.incarnation())
                .setStatus(toProto(state.status()))
                .setLastUpdateMs(state.lastUpdateMs())
                .setApEpoch(state.apEpoch())
                .build();
    }

    /** proto MemberState → 领域成员状态；未知状态保守映射为 SUSPECT 而不是 ALIVE。 */
    public static MemberState memberStateFromProto(com.meepio.middleware.weaver.proto.MemberState state) {
        if (state == null) {
            throw new IllegalArgumentException("member state is required");
        }
        return new MemberState(requireNonEmpty(state.getNodeId(), "member_state.node_id"), state.getHost(),
                state.getPort(), state.getUpEpoch(), state.getIncarnation(),
                memberStatusFromProto(state.getStatus()), state.getLastUpdateMs(), state.getApEpoch());
    }

    /** 领域 Gossip 消息 → proto GossipRequest（写协议版本与发送时间）。 */
    public static com.meepio.middleware.weaver.proto.GossipRequest toProto(GossipMessage message, int protocolVersion) {
        com.meepio.middleware.weaver.proto.GossipRequest.Builder builder =
                com.meepio.middleware.weaver.proto.GossipRequest.newBuilder()
                        .setProtocolVersion(protocolVersion)
                        .setSendTimeMs(message.sentAtMs());
        if (message.sender() != null) {
            builder.setSender(toProto(message.sender()));
        }
        for (MemberState state : message.members()) {
            builder.addMembers(toProto(state));
        }
        return builder.build();
    }

    /** proto GossipRequest → 领域 Gossip 消息。 */
    public static GossipMessage gossipFromProto(com.meepio.middleware.weaver.proto.GossipRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("gossip request is required");
        }
        MemberState sender = request.hasSender() ? memberStateFromProto(request.getSender()) : null;
        List<MemberState> members = new ArrayList<MemberState>(request.getMembersCount());
        for (com.meepio.middleware.weaver.proto.MemberState state : request.getMembersList()) {
            members.add(memberStateFromProto(state));
        }
        return new GossipMessage(sender, members, request.getSendTimeMs());
    }

    /** proto GossipResponse → 领域 Gossip 消息（响应无发送时间，sentAtMs 用接收时刻填充）。 */
    public static GossipMessage gossipFromProto(com.meepio.middleware.weaver.proto.GossipResponse response,
                                                long receivedAtMs) {
        if (response == null) {
            throw new IllegalArgumentException("gossip response is required");
        }
        MemberState sender = response.hasSender() ? memberStateFromProto(response.getSender()) : null;
        List<MemberState> members = new ArrayList<MemberState>(response.getMembersCount());
        for (com.meepio.middleware.weaver.proto.MemberState state : response.getMembersList()) {
            members.add(memberStateFromProto(state));
        }
        return new GossipMessage(sender, members, receivedAtMs);
    }

    /** proto ErrorCode → 领域错误码；UNSPECIFIED 在可选响应字段中按 OK 兼容处理。 */
    private static ErrorCode responseCode(com.meepio.middleware.weaver.proto.ErrorCode protoCode) {
        if (protoCode == null || protoCode == com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED) {
            return ErrorCode.OK;
        }
        return GrpcErrorMapper.fromProto(protoCode);
    }

    /** 必填文本校验：null 或空串抛 IllegalArgumentException。 */
    private static String requireNonEmpty(String value, String field) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value;
    }
}
