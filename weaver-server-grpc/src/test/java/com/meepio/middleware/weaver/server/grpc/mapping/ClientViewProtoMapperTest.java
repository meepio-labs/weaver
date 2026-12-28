package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.view.ClientInstanceView;
import com.meepio.middleware.weaver.ap.push.view.ClientServicePolicy;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.proto.PushType;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 客户端视图 proto 映射单测：覆盖 ServiceView 投影字段、payload 确定性编码、
 * 推送/拉取分片共享 snapshotId/checksum、空视图仍产出一片，以及非法分片大小拒绝。
 */
class ClientViewProtoMapperTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.of("ns", "default", "orders");

    /** 构造包含一个实例的客户端快照。 */
    private static ClientServiceSnapshot snapshot() {
        Map<String, String> metadata = new TreeMap<String, String>();
        metadata.put("lane", "blue");
        ClientInstanceView view = new ClientInstanceView(
                InstanceKey.of(SERVICE, "10.0.0.1", 8080), "inst-1", Durability.EPHEMERAL,
                HealthStatus.HEALTHY, 100, true, metadata, "http", "zone-a", "region-a", "1.0.0", "c1", true);
        return new ClientServiceSnapshot(SERVICE, 7L, 3L, Collections.singletonList(view), "digest-abc");
    }

    /** 验证客户端快照投影为 proto ServiceView 时字段完整且不携带内部元数据。 */
    @Test
    void toServiceViewProjectsClientVisibleFields() {
        ServiceView view = ClientViewProtoMapper.toServiceView(snapshot());

        assertThat(view.getServiceKey().getNamespace()).isEqualTo("ns");
        assertThat(view.getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(view.getServiceKey().getGroup()).isEqualTo("default");
        assertThat(view.getInstancesList()).hasSize(1);
        com.meepio.middleware.weaver.proto.InstanceView instance = view.getInstances(0);
        assertThat(instance.getKey().getHost()).isEqualTo("10.0.0.1");
        assertThat(instance.getKey().getPort()).isEqualTo(8080);
        assertThat(instance.getInstanceId()).isEqualTo("inst-1");
        assertThat(instance.getCluster()).isEqualTo("c1");
        assertThat(instance.getDurability()).isEqualTo(com.meepio.middleware.weaver.proto.Durability.EPHEMERAL);
        assertThat(instance.getHealth()).isEqualTo(com.meepio.middleware.weaver.proto.HealthStatus.HEALTHY);
        assertThat(instance.getWeight()).isEqualTo(100);
        assertThat(instance.getEnabled()).isTrue();
        assertThat(instance.getMetadataMap()).containsEntry("lane", "blue");
        assertThat(instance.getEphemeralAlive()).isTrue();
    }

    /** 验证 payload 编码确定性：同一快照多次编码字节完全一致，checksum 与 SHA-256 对齐。 */
    @Test
    void payloadEncodingIsDeterministicAndChecksumMatches() {
        ClientServiceSnapshot snapshot = snapshot();
        byte[] first = ClientViewProtoMapper.encodePayload(snapshot);
        byte[] second = ClientViewProtoMapper.encodePayload(snapshot);

        assertThat(first).isEqualTo(second);
        List<ServicePush> frames = ClientViewProtoMapper.toPushFrames(snapshot, 1024, 1);
        assertThat(frames).hasSize(1);
        ServicePush frame = frames.get(0);
        assertThat(frame.getPushType()).isEqualTo(PushType.SNAPSHOT);
        assertThat(frame.getSnapshot().getChecksum()).isEqualTo(StableSerializer.sha256Hex(first));
        assertThat(frame.getNeedSnapshot()).isFalse();
        assertThat(frame.getApRev()).isEqualTo(7L);
        assertThat(frame.getCpRev()).isEqualTo(3L);
        assertThat(frame.getViewDigest()).isEqualTo("digest-abc");
        assertThat(frame.getSnapshot().getSnapshotId()).isEqualTo(ClientViewProtoMapper.snapshotId(snapshot));
    }

    /** 验证小分片下推送帧与拉取分片数量一致、索引连续、共享 snapshotId/checksum，且可重组回原视图。 */
    @Test
    void chunkedPushFramesAndSnapshotChunksCanBeReassembled() throws Exception {
        ClientServiceSnapshot snapshot = snapshot();
        byte[] payload = ClientViewProtoMapper.encodePayload(snapshot);
        int chunkBytes = 8;

        List<ServicePush> pushFrames = ClientViewProtoMapper.toPushFrames(snapshot, chunkBytes, 1);
        List<ServiceSnapshotChunk> chunks = ClientViewProtoMapper.toSnapshotChunks(snapshot, chunkBytes);

        assertThat(pushFrames.size()).isGreaterThan(1);
        assertThat(chunks).hasSameSizeAs(pushFrames);
        String snapshotId = ClientViewProtoMapper.snapshotId(snapshot);
        String checksum = StableSerializer.sha256Hex(payload);
        ByteArrayOutputStream pushJoined = new ByteArrayOutputStream();
        ByteArrayOutputStream fetchJoined = new ByteArrayOutputStream();
        for (int i = 0; i < chunks.size(); i++) {
            ServicePush pushChunk = pushFrames.get(i);
            assertThat(pushChunk.getSnapshot().getChunkIndex()).isEqualTo(i);
            assertThat(pushChunk.getSnapshot().getChunkCount()).isEqualTo(chunks.size());
            assertThat(pushChunk.getSnapshot().getSnapshotId()).isEqualTo(snapshotId);
            assertThat(pushChunk.getSnapshot().getChecksum()).isEqualTo(checksum);
            pushJoined.write(pushChunk.getSnapshot().getPayload().toByteArray());

            ServiceSnapshotChunk chunk = chunks.get(i);
            assertThat(chunk.getChunkIndex()).isEqualTo(i);
            assertThat(chunk.getChunkCount()).isEqualTo(chunks.size());
            assertThat(chunk.getSnapshotId()).isEqualTo(snapshotId);
            assertThat(chunk.getChecksum()).isEqualTo(checksum);
            assertThat(chunk.getApRev()).isEqualTo(7L);
            assertThat(chunk.getCpRev()).isEqualTo(3L);
            assertThat(chunk.getViewDigest()).isEqualTo("digest-abc");
            fetchJoined.write(chunk.getPayload().toByteArray());
        }
        assertThat(pushJoined.toByteArray()).isEqualTo(payload);
        assertThat(fetchJoined.toByteArray()).isEqualTo(payload);
        assertThat(ServiceView.parseFrom(fetchJoined.toByteArray()).getInstancesList()).hasSize(1);
    }

    /** 验证空实例视图仍产出 1 个完整分片，客户端能解析为空实例列表并完成空视图替换。 */
    @Test
    void emptySnapshotStillProducesSingleChunk() throws Exception {
        ClientServiceSnapshot empty = new ClientServiceSnapshot(SERVICE, 0L, 0L,
                Collections.<ClientInstanceView>emptyList(), "digest-empty");

        List<ServicePush> frames = ClientViewProtoMapper.toPushFrames(empty, 64, 1);
        List<ServiceSnapshotChunk> chunks = ClientViewProtoMapper.toSnapshotChunks(empty, 64);

        assertThat(frames).hasSize(1);
        assertThat(frames.get(0).getSnapshot().getChunkCount()).isEqualTo(1);
        assertThat(frames.get(0).getSnapshot().getChunkIndex()).isZero();
        assertThat(chunks).hasSize(1);
        assertThat(chunks.get(0).getChunkCount()).isEqualTo(1);
        assertThat(chunks.get(0).getChunkIndex()).isZero();
        ServiceView view = ServiceView.parseFrom(chunks.get(0).getPayload());
        assertThat(view.getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(view.getInstancesList()).isEmpty();
    }

    /** 验证 needSnapshot 通知帧不携带 body、need_snapshot=true 且携带最新版本与摘要。 */
    @Test
    void needSnapshotFrameIsLightweightNotification() {
        ServicePush frame = ClientViewProtoMapper.needSnapshotFrame(SERVICE, 9L, 4L, "digest-x", 1);

        assertThat(frame.getNeedSnapshot()).isTrue();
        assertThat(frame.hasSnapshot()).isFalse();
        assertThat(frame.hasDelta()).isFalse();
        assertThat(frame.getApRev()).isEqualTo(9L);
        assertThat(frame.getCpRev()).isEqualTo(4L);
        assertThat(frame.getViewDigest()).isEqualTo("digest-x");
        assertThat(frame.getPushType()).isEqualTo(PushType.SNAPSHOT);
    }

    /** 验证非正分片大小在入口处被拒绝。 */
    @Test
    void nonPositiveChunkSizeIsRejected() {
        final ClientServiceSnapshot snapshot = snapshot();
        assertThatThrownBy(new org.assertj.core.api.ThrowableAssert.ThrowingCallable() {
            @Override
            public void call() {
                ClientViewProtoMapper.toPushFrames(snapshot, 0, 1);
            }
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(new org.assertj.core.api.ThrowableAssert.ThrowingCallable() {
            @Override
            public void call() {
                ClientViewProtoMapper.toSnapshotChunks(snapshot, -1);
            }
        }).isInstanceOf(IllegalArgumentException.class);
    }

    /** 验证 M2 合并视图的服务策略（启用位/默认权重/标签）完整投影到 ServiceView.policy。 */
    @Test
    void toServiceViewProjectsServicePolicy() {
        Map<String, String> labels = new TreeMap<String, String>();
        labels.put("tier", "gold");
        labels.put("owner", "trade");
        ClientServicePolicy policy = ClientServicePolicy.of(true, 60, labels);
        ClientServiceSnapshot snapshot = new ClientServiceSnapshot(SERVICE, 9L, 5L,
                Collections.<ClientInstanceView>emptyList(), policy, "digest-policy");

        ServiceView view = ClientViewProtoMapper.toServiceView(snapshot);

        assertThat(view.hasPolicy()).isTrue();
        assertThat(view.getPolicy().getEnabled()).isTrue();
        assertThat(view.getPolicy().getDefaultWeight()).isEqualTo(60);
        assertThat(view.getPolicy().getLabelsMap()).containsEntry("tier", "gold")
                .containsEntry("owner", "trade");
    }

    /** 未接入 CP 的旧快照默认携带默认策略（enabled=true/defaultWeight=0/空标签）。 */
    @Test
    void defaultPolicyIsProjectedForLegacySnapshot() {
        ServiceView view = ClientViewProtoMapper.toServiceView(snapshot());

        assertThat(view.hasPolicy()).isTrue();
        assertThat(view.getPolicy().getEnabled()).isTrue();
        assertThat(view.getPolicy().getDefaultWeight()).isZero();
        assertThat(view.getPolicy().getLabelsMap()).isEmpty();
    }
}
