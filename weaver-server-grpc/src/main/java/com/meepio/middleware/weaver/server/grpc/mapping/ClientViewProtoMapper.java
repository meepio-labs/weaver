package com.meepio.middleware.weaver.server.grpc.mapping;

import com.google.protobuf.ByteString;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.view.ClientInstanceView;
import com.meepio.middleware.weaver.ap.push.view.ClientServicePolicy;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServicePolicy;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.proto.SnapshotFrame;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 客户端合并视图（{@link ClientServiceSnapshot}）到对外 proto 帧的唯一编码入口。
 * <p>
 * 边界约束：本类只投影客户端可见字段（{@code ServiceView} / {@code ServicePush} /
 * {@code ServiceSnapshotChunk}），绝不携带 anchor、epoch/seq、墓碑、健康 overlay 明细等内部元数据；
 * 内部快照的 proto 编码（ClusterService 内部同步）必须使用独立映射，二者不得复用。
 * <p>
 * 摘要口径：视图摘要直接采用装配阶段按规范字段顺序计算的 {@code viewDigest}，
 * 帧内同时携带 {@code (apRev, cpRev)} 与摘要，供客户端校验应用结果与目标版本一致。
 */
public final class ClientViewProtoMapper {
    /** 工具类，禁止实例化。 */
    private ClientViewProtoMapper() {
    }

    /**
     * 把客户端快照投影为 proto {@code ServiceView}。
     * 实例顺序保持快照列表顺序（装配阶段来自不可变账本遍历），保证跨节点一致。
     */
    public static ServiceView toServiceView(ClientServiceSnapshot snapshot) {
        ServiceView.Builder builder = ServiceView.newBuilder()
                .setServiceKey(ProtoConverter.toProto(snapshot.serviceKey()));
        for (ClientInstanceView view : snapshot.instances()) {
            builder.addInstances(toInstanceView(view));
        }
        // 服务策略属于客户端可见投影（M2 合并视图）：启用位、默认权重与扩展标签随视图一起下发。
        // 未接入 CP 时快照携带的是默认策略（enabled=true/defaultWeight=0/无标签），语义与 M1 一致。
        builder.setPolicy(toServicePolicy(snapshot.policy()));
        return builder.build();
    }

    /**
     * 客户端服务策略投影 → proto {@code ServicePolicy}。
     * <p>
     * 字段口径：{@code enabled} 透传策略启用位；{@code default_weight} 做非负保护（proto 为 uint32）；
     * {@code labels} 来自装配阶段的有序 TreeMap，遍历顺序稳定。
     */
    public static ServicePolicy toServicePolicy(ClientServicePolicy policy) {
        ClientServicePolicy resolved = policy == null ? ClientServicePolicy.defaultPolicy() : policy;
        return ServicePolicy.newBuilder()
                .setEnabled(resolved.enabled())
                .setDefaultWeight(Math.max(0, resolved.defaultWeight()))
                .putAllLabels(resolved.labels())
                .build();
    }

    /** 单个客户端实例视图 → proto InstanceView。 */
    public static InstanceView toInstanceView(ClientInstanceView view) {
        InstanceView.Builder builder = InstanceView.newBuilder()
                .setKey(ProtoConverter.toProto(view.key()))
                .setInstanceId(view.instanceId() == null ? "" : view.instanceId())
                .setDurability(ProtoConverter.toProto(view.durability()))
                .setHealth(ProtoConverter.toProto(view.health()))
                .setWeight(Math.max(0, view.weight()))
                .setEnabled(view.enabled())
                .setProtocol(view.protocol())
                .setZone(view.zone())
                .setRegion(view.region())
                .setVersion(view.version())
                .setCluster(view.cluster())
                .setEphemeralAlive(view.ephemeralAlive());
        for (Map.Entry<String, String> meta : view.metadata().entrySet()) {
            builder.putMetadata(meta.getKey(), meta.getValue());
        }
        return builder.build();
    }

    /**
     * 确定性编码客户端视图 payload：统一走 {@link StableSerializer}，保证 map 字段顺序稳定、
     * 同一视图在不同节点编码得到完全相同的字节与摘要。
     */
    public static byte[] encodePayload(ClientServiceSnapshot snapshot) {
        return StableSerializer.serialize(toServiceView(snapshot));
    }

    /** 计算快照标识：同节点、同服务、同版本二元组下稳定可复现；客户端据此独立重组分片。 */
    public static String snapshotId(ClientServiceSnapshot snapshot) {
        return snapshot.serviceKey() + "#" + snapshot.apRev() + "#" + snapshot.cpRev();
    }

    /**
     * 把客户端快照编码为一组推送帧（每片一个 {@link ServicePush}）。
     * <p>
     * 切片规则：完整 payload 按 {@code chunkBytes} 切分；即使 payload 为空也产出 1 片（chunkCount=1），
     * 保证客户端总能收到完整视图并完成空视图替换。所有分片共享同一个 snapshotId 与整体 checksum。
     *
     * @param snapshot        客户端快照
     * @param chunkBytes      单分片最大 payload 字节数（必须为正）
     * @param protocolVersion 服务端协议版本
     * @return 推送帧列表（按 chunkIndex 升序）
     */
    public static List<ServicePush> toPushFrames(ClientServiceSnapshot snapshot, int chunkBytes,
                                                 int protocolVersion) {
        if (chunkBytes <= 0) {
            throw new IllegalArgumentException("chunkBytes must be positive");
        }
        byte[] payload = encodePayload(snapshot);
        String snapshotId = snapshotId(snapshot);
        String checksum = StableSerializer.sha256Hex(payload);
        List<int[]> ranges = chunkRanges(payload.length, chunkBytes);
        int chunkCount = ranges.size();
        List<ServicePush> frames = new ArrayList<ServicePush>(chunkCount);
        for (int i = 0; i < chunkCount; i++) {
            int[] range = ranges.get(i);
            byte[] slice = slice(payload, range[0], range[1]);
            SnapshotFrame frame = SnapshotFrame.newBuilder()
                    .setSnapshotId(snapshotId)
                    .setChunkIndex(i)
                    .setChunkCount(chunkCount)
                    .setChecksum(checksum)
                    .setPayload(ByteString.copyFrom(slice))
                    .build();
            frames.add(ServicePush.newBuilder()
                    .setServiceKey(ProtoConverter.toProto(snapshot.serviceKey()))
                    .setProtocolVersion(protocolVersion)
                    // M1 只实现完整快照推送：DELTA 在 M2 以开关灰度接入，类型固定为 SNAPSHOT。
                    .setPushType(com.meepio.middleware.weaver.proto.PushType.SNAPSHOT)
                    .setApRev(snapshot.apRev())
                    .setCpRev(snapshot.cpRev())
                    .setNeedSnapshot(false)
                    .setViewDigest(snapshot.viewDigest() == null ? "" : snapshot.viewDigest())
                    .setSnapshot(frame)
                    .build());
        }
        return frames;
    }

    /**
     * 构造轻量 needSnapshot 通知帧：不携带视图 body，只告知最新版本与摘要，
     * 客户端必须通过 {@code FetchServiceSnapshot} 主动拉取完整快照补齐。
     */
    public static ServicePush needSnapshotFrame(ServiceKey serviceKey, long apRev, long cpRev,
                                                String viewDigest, int protocolVersion) {
        return ServicePush.newBuilder()
                .setServiceKey(ProtoConverter.toProto(serviceKey))
                .setProtocolVersion(protocolVersion)
                .setPushType(com.meepio.middleware.weaver.proto.PushType.SNAPSHOT)
                .setApRev(apRev)
                .setCpRev(cpRev)
                .setNeedSnapshot(true)
                .setViewDigest(viewDigest == null ? "" : viewDigest)
                .build();
    }

    /**
     * 把客户端快照编码为主动拉取接口使用的分片流（{@link ServiceSnapshotChunk}）。
     * 字段与推送帧保持同一 payload/checksum/snapshotId 语义，客户端可用同一套重组逻辑。
     */
    public static List<ServiceSnapshotChunk> toSnapshotChunks(ClientServiceSnapshot snapshot, int chunkBytes) {
        if (chunkBytes <= 0) {
            throw new IllegalArgumentException("chunkBytes must be positive");
        }
        byte[] payload = encodePayload(snapshot);
        String snapshotId = snapshotId(snapshot);
        String checksum = StableSerializer.sha256Hex(payload);
        List<int[]> ranges = chunkRanges(payload.length, chunkBytes);
        int chunkCount = ranges.size();
        List<ServiceSnapshotChunk> chunks = new ArrayList<ServiceSnapshotChunk>(chunkCount);
        for (int i = 0; i < chunkCount; i++) {
            int[] range = ranges.get(i);
            chunks.add(ServiceSnapshotChunk.newBuilder()
                    .setServiceKey(ProtoConverter.toProto(snapshot.serviceKey()))
                    .setSnapshotId(snapshotId)
                    .setChunkIndex(i)
                    .setChunkCount(chunkCount)
                    .setChecksum(checksum)
                    .setPayload(ByteString.copyFrom(slice(payload, range[0], range[1])))
                    .setApRev(snapshot.apRev())
                    .setCpRev(snapshot.cpRev())
                    .setViewDigest(snapshot.viewDigest() == null ? "" : snapshot.viewDigest())
                    .build());
        }
        return chunks;
    }

    /** 计算切片区间 {@code [start, end)} 列表；空 payload 固定返回一个空片 {@code [0,0)}。 */
    private static List<int[]> chunkRanges(int length, int chunkBytes) {
        List<int[]> ranges = new ArrayList<int[]>();
        if (length == 0) {
            ranges.add(new int[]{0, 0});
            return ranges;
        }
        for (int start = 0; start < length; start += chunkBytes) {
            ranges.add(new int[]{start, Math.min(length, start + chunkBytes)});
        }
        return ranges;
    }

    /** 拷贝 payload 的指定区间，避免大数组切片产生视图引用导致原数组长期驻留。 */
    private static byte[] slice(byte[] payload, int start, int end) {
        byte[] slice = new byte[end - start];
        System.arraycopy(payload, start, slice, 0, slice.length);
        return slice;
    }
}
