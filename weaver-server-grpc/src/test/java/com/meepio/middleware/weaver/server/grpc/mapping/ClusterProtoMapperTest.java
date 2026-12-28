package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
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
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ClusterProtoMapper} 单测：覆盖实例记录（含墓碑）、健康记录、变更事件、
 * 同步批次、epoch 通告、摘要与内部 AP 快照的 proto 往返语义。
 */
class ClusterProtoMapperTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = InstanceFixtures.service("orders");
    /** 测试实例键。 */
    private static final InstanceKey INSTANCE_KEY = InstanceKey.of(SERVICE, "10.0.0.1", 8080);
    /** 测试源节点。 */
    private static final String SOURCE = "node-a";

    /** 构造一条活实例记录。 */
    private static InstanceRecord liveRecord() {
        InstanceRegistration registration = InstanceRegistration.of(SERVICE, "10.0.0.1", 8080,
                new LinkedHashMap<String, String>() {{
                    put("lane", "blue");
                    put("version", "v2");
                }}, "http", "zone-a", "region-a", "1.2.3", "default");
        return InstanceRecord.registered(INSTANCE_KEY, SOURCE + ":3:7", SOURCE, 3L, 7L, "sess-1",
                registration, EventVersion.of(1_000L, 2L, SOURCE, false), 900L);
    }

    /** 验证内部 AP 快照往返：records（含墓碑）、health、anchors 与 capturedAtMs 完整保留，apRev 占位为 0。 */
    @Test
    void internalSnapshotRoundTripPreservesAllInternalFields() {
        InstanceRecord live = liveRecord();
        InstanceRecord tombstone = live.asTombstone(9L,
                EventVersion.of(2_000L, 0L, SOURCE, true), DeleteReason.CLIENT_DEREGISTER);
        PersistentMap<InstanceKey, InstanceRecord> records = PersistentMap.<InstanceKey, InstanceRecord>empty()
                .put(live.key(), live);
        HealthRecord health = HealthRecord.of(INSTANCE_KEY, "node-b", HealthStatus.UNHEALTHY,
                Hlc.of(3_000L, 1L, "node-b"), 4L, 5L);
        PersistentMap<HealthKey, HealthRecord> healthMap = PersistentMap.<HealthKey, HealthRecord>empty()
                .put(HealthKey.of(INSTANCE_KEY, "node-b"), health);
        PersistentMap<String, SourceAnchor> anchors = PersistentMap.<String, SourceAnchor>empty()
                .put(SOURCE, new SourceAnchor(SOURCE, 3L, 9L, 2L));
        InternalApSnapshot snapshot = new InternalApSnapshot(SERVICE, 42L, records, healthMap, anchors, 5_000L);

        com.meepio.middleware.weaver.proto.InternalApSnapshot proto = ClusterProtoMapper.toProto(snapshot);
        InternalApSnapshot mapped = ClusterProtoMapper.internalSnapshotFromProto(proto);

        assertThat(mapped.serviceKey()).isEqualTo(SERVICE);
        assertThat(mapped.apRev()).isZero();
        assertThat(mapped.capturedAtMs()).isEqualTo(5_000L);
        InstanceRecord mappedRecord = mapped.records().get(live.key());
        assertThat(mappedRecord).isNotNull();
        assertThat(mappedRecord.instanceId()).isEqualTo(live.instanceId());
        assertThat(mappedRecord.sourceNodeId()).isEqualTo(SOURCE);
        assertThat(mappedRecord.epoch()).isEqualTo(3L);
        assertThat(mappedRecord.seq()).isEqualTo(7L);
        assertThat(mappedRecord.sessionId()).isEqualTo("sess-1");
        assertThat(mappedRecord.metadata()).containsEntry("lane", "blue").containsEntry("version", "v2");
        assertThat(mappedRecord.protocol()).isEqualTo("http");
        assertThat(mappedRecord.zone()).isEqualTo("zone-a");
        assertThat(mappedRecord.version()).isEqualTo("1.2.3");
        assertThat(mappedRecord.deleted()).isFalse();
        HealthRecord mappedHealth = mapped.health().get(HealthKey.of(INSTANCE_KEY, "node-b"));
        assertThat(mappedHealth).isNotNull();
        assertThat(mappedHealth.status()).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(mappedHealth.eventVersion().physicalMs()).isEqualTo(3_000L);
        assertThat(mappedHealth.probeEpoch()).isEqualTo(4L);
        assertThat(mappedHealth.probeSeq()).isEqualTo(5L);
        assertThat(mapped.anchors().get(SOURCE)).isEqualTo(new SourceAnchor(SOURCE, 3L, 9L, 2L));
        // 墓碑单独校验：deleted 标记与删除原因必须跨传输保留。
        InternalApSnapshot tombstoneOnly = new InternalApSnapshot(SERVICE, 0L,
                PersistentMap.<InstanceKey, InstanceRecord>empty().put(tombstone.key(), tombstone),
                PersistentMap.<HealthKey, HealthRecord>empty(), PersistentMap.<String, SourceAnchor>empty(), 1L);
        InstanceRecord mappedTombstone = ClusterProtoMapper.internalSnapshotFromProto(
                ClusterProtoMapper.toProto(tombstoneOnly)).records().get(tombstone.key());
        assertThat(mappedTombstone).isNotNull();
        assertThat(mappedTombstone.deleted()).isTrue();
        assertThat(mappedTombstone.deleteReason()).isEqualTo(DeleteReason.CLIENT_DEREGISTER);
        assertThat(mappedTombstone.eventVersion().tombstone()).isTrue();
    }

    /** 同步批次往返：事件顺序、truncated、oldest/latest/prunedThroughSeq 与墓碑事件完整保留。 */
    @Test
    void syncBatchRoundTripPreservesEventsAndWatermarks() {
        InstanceRecord live = liveRecord();
        ChangeEvent register = ChangeEvent.forRecord(SOURCE, 3L, 7L, ChangeType.REGISTER, live);
        InstanceRecord tombstone = live.asTombstone(8L,
                EventVersion.of(1_500L, 0L, SOURCE, true), DeleteReason.CLIENT_CLOSE);
        ChangeEvent deregister = ChangeEvent.forRecord(SOURCE, 3L, 8L, ChangeType.DEREGISTER, tombstone);
        HealthRecord health = HealthRecord.of(INSTANCE_KEY, "node-b", HealthStatus.HEALTHY,
                Hlc.of(1_600L, 0L, "node-b"), 3L, 9L);
        ChangeEvent healthEvent = ChangeEvent.forHealth(SOURCE, 3L, 9L, health);
        SyncBatch batch = new SyncBatch(SOURCE, 3L, SERVICE, Arrays.asList(register, deregister, healthEvent),
                true, 5L, 9L, 4L);

        SyncBatch mapped = ClusterProtoMapper.syncBatchFromProto(ClusterProtoMapper.toProto(batch));

        assertThat(mapped.sourceNodeId()).isEqualTo(SOURCE);
        assertThat(mapped.epoch()).isEqualTo(3L);
        assertThat(mapped.serviceKey()).isEqualTo(SERVICE);
        assertThat(mapped.truncated()).isTrue();
        assertThat(mapped.oldestSeq()).isEqualTo(5L);
        assertThat(mapped.latestSeq()).isEqualTo(9L);
        assertThat(mapped.prunedThroughSeq()).isEqualTo(4L);
        assertThat(mapped.events()).hasSize(3);
        assertThat(mapped.events().get(0).changeType()).isEqualTo(ChangeType.REGISTER);
        assertThat(mapped.events().get(0).record().key()).isEqualTo(INSTANCE_KEY);
        assertThat(mapped.events().get(1).changeType()).isEqualTo(ChangeType.DEREGISTER);
        assertThat(mapped.events().get(1).record().deleted()).isTrue();
        assertThat(mapped.events().get(1).record().deleteReason()).isEqualTo(DeleteReason.CLIENT_CLOSE);
        assertThat(mapped.events().get(2).changeType()).isEqualTo(ChangeType.HEALTH_STATUS);
        assertThat(mapped.events().get(2).health().status()).isEqualTo(HealthStatus.HEALTHY);
    }

    /** epoch 通告与回执往返：字段与错误码保持一致。 */
    @Test
    void epochAnnouncementAndAckRoundTrip() {
        EpochAnnouncement announcement = new EpochAnnouncement(SOURCE, 11L, 12L, 1_700_000L);
        EpochAnnouncement mapped = ClusterProtoMapper.epochAnnouncementFromProto(
                ClusterProtoMapper.toProto(announcement));
        assertThat(mapped.nodeId()).isEqualTo(SOURCE);
        assertThat(mapped.apEpoch()).isEqualTo(11L);
        assertThat(mapped.upEpoch()).isEqualTo(12L);
        assertThat(mapped.startedAtMs()).isEqualTo(1_700_000L);

        EpochAnnounceAck ack = new EpochAnnounceAck(false, 15L, ErrorCode.EPOCH_ROLLBACK, "too old");
        EpochAnnounceAck mappedAck = ClusterProtoMapper.epochAnnounceAckFromProto(
                ClusterProtoMapper.toProto(ack));
        assertThat(mappedAck.accepted()).isFalse();
        assertThat(mappedAck.recordedEpoch()).isEqualTo(15L);
        assertThat(mappedAck.code()).isEqualTo(ErrorCode.EPOCH_ROLLBACK);
        assertThat(mappedAck.message()).isEqualTo("too old");
    }

    /** 服务摘要往返：anchor 向量、最大截断水位与错误分支保留。 */
    @Test
    void serviceDigestRoundTrip() {
        Map<String, SourceAnchor> anchors = new LinkedHashMap<String, SourceAnchor>();
        anchors.put(SOURCE, new SourceAnchor(SOURCE, 3L, 8L, 6L));
        anchors.put("node-b", new SourceAnchor("node-b", 2L, 4L, 1L));
        ServiceDigestResult result = ServiceDigestResult.success(SERVICE, "abc", 10L, 0L, anchors, 6L);

        ServiceDigestResult mapped = ClusterProtoMapper.serviceDigestResultFromProto(
                ClusterProtoMapper.toProto(result));

        assertThat(mapped.ok()).isTrue();
        assertThat(mapped.serviceKey()).isEqualTo(SERVICE);
        assertThat(mapped.digest()).isEqualTo("abc");
        assertThat(mapped.apRev()).isEqualTo(10L);
        assertThat(mapped.cpRev()).isZero();
        assertThat(mapped.prunedThroughSeq()).isEqualTo(6L);
        assertThat(mapped.anchors()).containsEntry(SOURCE, new SourceAnchor(SOURCE, 3L, 8L, 6L));
        assertThat(mapped.anchors()).containsEntry("node-b", new SourceAnchor("node-b", 2L, 4L, 1L));

        ServiceDigestResult failure = ServiceDigestResult.failure(SERVICE, ErrorCode.INVALID_ARGUMENT, "bad");
        ServiceDigestResult mappedFailure = ClusterProtoMapper.serviceDigestResultFromProto(
                ClusterProtoMapper.toProto(failure));
        assertThat(mappedFailure.ok()).isFalse();
        assertThat(mappedFailure.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(mappedFailure.message()).isEqualTo("bad");
    }

    /** 缺少必填 source_node_id 的批次/事件必须被显式拒绝，不能生成无源脏数据。 */
    @Test
    void rejectsMissingSourceNodeId() {
        com.meepio.middleware.weaver.proto.ChangeBatch emptyBatch =
                com.meepio.middleware.weaver.proto.ChangeBatch.newBuilder().build();
        assertThatThrownBy(() -> ClusterProtoMapper.syncBatchFromProto(emptyBatch))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source_node_id");
    }
}
