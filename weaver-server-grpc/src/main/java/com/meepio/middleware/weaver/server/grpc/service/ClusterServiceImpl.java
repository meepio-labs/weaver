package com.meepio.middleware.weaver.server.grpc.service;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.epoch.EpochRegistry;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.SwimRuntime;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.ap.sync.digest.ServiceDigestCalculator;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.proto.AnnounceEpochRequest;
import com.meepio.middleware.weaver.proto.AnnounceEpochResponse;
import com.meepio.middleware.weaver.proto.ChangeBatch;
import com.meepio.middleware.weaver.proto.ClusterServiceGrpc;
import com.meepio.middleware.weaver.proto.FetchInternalSnapshotRequest;
import com.meepio.middleware.weaver.proto.GossipRequest;
import com.meepio.middleware.weaver.proto.GossipResponse;
import com.meepio.middleware.weaver.proto.InternalSnapshotChunk;
import com.meepio.middleware.weaver.proto.PingRequest;
import com.meepio.middleware.weaver.proto.PingResponse;
import com.meepio.middleware.weaver.proto.PullChangesRequest;
import com.meepio.middleware.weaver.proto.ServiceDigestRequest;
import com.meepio.middleware.weaver.proto.ServiceDigestResponse;
import com.meepio.middleware.weaver.proto.SyncAck;
import com.meepio.middleware.weaver.proto.SyncFrame;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ClusterProtoMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.transport.PingForwarder;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 节点间集群协议 {@code ClusterService} 的 gRPC 服务实现（M1b 集群同步 + SWIM 接入层）。
 * <p>
 * 提供的能力与方法语义：
 * <ul>
 *   <li>{@link #announceEpoch}：启动 epoch 通告，拒绝回退（{@code EPOCH_ROLLBACK}）；
 *       接受后立即对所有已知服务执行 {@code resetForNewEpoch}，使对端无需等待首条变更即可
 *       进入快照对齐；</li>
 *   <li>{@link #ping} / {@link #gossip}：SWIM 成员探测与反熵交换；代理 Ping 通过
 *       {@link PingForwarder} 直接转发并强制清除 proxy 标志，避免代理链递归；</li>
 *   <li>{@link #clusterSync}：接收对端推送的 {@code SyncFrame}（epoch 通告 + 变更批次），
 *       返回 {@code SyncAck}；批次处理返回 needSnapshot 时立即登记快照对齐请求；</li>
 *   <li>{@link #pullChanges}：按请求区间从本节点源变更日志返回增量；source/epoch 不匹配或
 *       区间已被截断时返回 {@code truncated=true} 的空批次，促使对端升级快照；</li>
 *   <li>{@link #fetchInternalSnapshot}：捕获内部 AP 快照（整服务或单 source scope），
 *       序列化后按配置分片大小流式下发，整包 SHA-256 作为 checksum；</li>
 *   <li>{@link #serviceDigest}：计算服务摘要并透出 anchor 向量与最大截断水位。</li>
 * </ul>
 * <p>
 * 边界约束：
 * <ul>
 *   <li>本服务只处理集群内部协议（{@link InternalApSnapshot}），绝不与客户端
 *       {@code ClientServiceSnapshot} 混用；</li>
 *   <li>所有状态迁移走纯内存 AP 引擎/同步协调器，不直接执行 RPC；</li>
 *   <li>协议版本随请求头校验（0 兼容旧节点；高于本端版本返回 UNSUPPORTED_VERSION），
 *       用于滚动升级期间的新旧节点互通；</li>
 *   <li>错误统一经 {@link GrpcErrorMapper} 映射。</li>
 * </ul>
 */
public final class ClusterServiceImpl extends ClusterServiceGrpc.ClusterServiceImplBase {
    /** 失败响应在请求服务键不可解析时使用的占位键（仅用于协议回包，不进入状态机）。 */
    private static final ServiceKey INVALID_SERVICE_KEY = ServiceKey.of("invalid", "default", "invalid");

    /** AP 引擎：本地状态权威与源变更日志入口。 */
    private final ApEngine engine;
    /** 全局配置：协议版本、批大小、快照分片大小。 */
    private final RegistryConfig config;
    /** AP 同步协调器：epoch 重置、批次接收、快照请求登记。 */
    private final ApSyncCoordinator coordinator;
    /** epoch 水位注册表：防回退裁决。 */
    private final EpochRegistry epochRegistry;
    /** SWIM 成员运行时：响应 Ping 与处理 Gossip。 */
    private final SwimRuntime swimRuntime;
    /** Ping 转发器：处理 proxy=true 的间接探测请求，允许为 null（测试只测本节点时）。 */
    private final PingForwarder pingForwarder;
    /** 注入时钟：Ping 响应时刻与 Gossip 接收时间。 */
    private final Clock clock;

    /**
     * 构造集群服务实现。
     *
     * @param engine         AP 引擎，不能为空
     * @param config         全局配置，不能为空
     * @param coordinator    AP 同步协调器，不能为空
     * @param epochRegistry  epoch 水位注册表，不能为空
     * @param swimRuntime    SWIM 成员运行时，不能为空
     * @param pingForwarder  代理 Ping 转发器，允许为 null
     * @param clock          注入时钟，不能为空
     */
    public ClusterServiceImpl(ApEngine engine, RegistryConfig config, ApSyncCoordinator coordinator,
                              EpochRegistry epochRegistry, SwimRuntime swimRuntime,
                              PingForwarder pingForwarder, Clock clock) {
        if (engine == null || config == null || coordinator == null || epochRegistry == null
                || swimRuntime == null || clock == null) {
            throw new IllegalArgumentException("engine, config, coordinator, epochRegistry, swimRuntime, clock are required");
        }
        this.engine = engine;
        this.config = config;
        this.coordinator = coordinator;
        this.epochRegistry = epochRegistry;
        this.swimRuntime = swimRuntime;
        this.pingForwarder = pingForwarder;
        this.clock = clock;
    }

    /**
     * 处理启动 epoch 通告。
     * <p>
     * 裁决顺序：先校验参数 → 查 {@link EpochRegistry} 防回退 → 接受后遍历本地全部服务
     * 执行 {@code resetForNewEpoch}（清理旧 source 状态并进入快照对齐）→ 返回确认。
     */
    @Override
    public void announceEpoch(AnnounceEpochRequest request, StreamObserver<AnnounceEpochResponse> responseObserver) {
        try {
            if (request == null || !request.hasAnnounce()) {
                respondAnnouncement(responseObserver, new EpochAnnounceAck(false, 0L,
                        ErrorCode.INVALID_ARGUMENT, "epoch_announce is required"));
                return;
            }
            requireSupportedVersion(request.getProtocolVersion());
            EpochAnnouncement announcement = ClusterProtoMapper.epochAnnouncementFromProto(request.getAnnounce());
            if (announcement.apEpoch() < 0L) {
                respondAnnouncement(responseObserver, new EpochAnnounceAck(false, 0L,
                        ErrorCode.INVALID_ARGUMENT, "ap_epoch must be non-negative"));
                return;
            }
            EpochRegistry.AnnounceDecision decision = epochRegistry.announce(
                    announcement.nodeId(), announcement.apEpoch());
            if (decision.accepted()) {
                // 接受新 epoch：对该源在所有已知服务上的状态执行重置并登记快照对齐。
                for (ServiceKey serviceKey : engine.serviceKeys()) {
                    coordinator.resetForNewEpoch(announcement.nodeId(), serviceKey, announcement.apEpoch());
                }
            }
            respondAnnouncement(responseObserver, new EpochAnnounceAck(decision.accepted(),
                    decision.recordedEpoch(), decision.code(), decision.message()));
        } catch (RegistryException unsupported) {
            respondAnnouncement(responseObserver, new EpochAnnounceAck(false, 0L,
                    unsupported.code(), messageOf(unsupported)));
        } catch (IllegalArgumentException invalid) {
            respondAnnouncement(responseObserver, new EpochAnnounceAck(false, 0L,
                    ErrorCode.INVALID_ARGUMENT, messageOf(invalid)));
        } catch (RuntimeException failure) {
            respondAnnouncement(responseObserver, new EpochAnnounceAck(false, 0L,
                    ErrorCode.INTERNAL, messageOf(failure)));
        }
    }

    /**
     * 处理 SWIM Ping 探测。
     * <p>
     * 分支流程：
     * <ol>
     *   <li>目标是本节点（target_node_id 为空或等于本节点 ID）→ 返回本地成员状态（ALIVE + 最新代次）；</li>
     *   <li>目标不是本节点且 {@code proxy=true} → 通过 {@link PingForwarder} 直接转发；
     *       转发器缺失或失败返回 UNAVAILABLE；</li>
     *   <li>目标不是本节点且非代理请求 → 返回 UNAVAILABLE（节点地址配置错误）。</li>
     * </ol>
     */
    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
        try {
            requireSupportedVersion(request == null ? 0 : request.getProtocolVersion());
            Long now = clock.currentTimeMillis();
            String targetNodeId = request == null ? "" : request.getTargetNodeId();
            boolean targetIsLocal = targetNodeId.isEmpty() || engine.localSourceNodeId().equals(targetNodeId);
            if (targetIsLocal) {
                MemberState local = swimRuntime.localState();
                PingResponse response = PingResponse.newBuilder()
                        .setNodeId(local.nodeId())
                        .setUpEpoch(local.upEpoch())
                        .setIncarnation(local.incarnation())
                        .setReceivedTimeMs(now)
                        .setCode(com.meepio.middleware.weaver.proto.ErrorCode.OK)
                        .setMessage("")
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
                return;
            }
            if (request.getProxy() && pingForwarder != null) {
                // 间接探测转发：由 PingForwarder 保证清除 proxy 标志并限定超时。
                PingResponse forwarded = pingForwarder.forward(request);
                responseObserver.onNext(forwarded == null ? pingError("forward returned empty") : forwarded);
                responseObserver.onCompleted();
                return;
            }
            responseObserver.onNext(pingError(request.getProxy()
                    ? "proxy forwarding unavailable" : "target node is not this node"));
            responseObserver.onCompleted();
        } catch (RegistryException unsupported) {
            responseObserver.onNext(pingError(unsupported.code(), messageOf(unsupported)));
            responseObserver.onCompleted();
        } catch (RuntimeException failure) {
            responseObserver.onNext(pingError(messageOf(failure)));
            responseObserver.onCompleted();
        }
    }

    /**
     * 处理 Gossip 反熵请求：合并对端成员向量并返回本地当前成员向量。
     * <p>
     * 返回向量由 {@link SwimRuntime#gossipMessage(long)} 构造，自动过滤超出 DEAD 谣言传播窗口的
     * 陈旧死讯，避免过期 DEAD 证据继续扩散。
     */
    @Override
    public void gossip(GossipRequest request, StreamObserver<GossipResponse> responseObserver) {
        try {
            requireSupportedVersion(request == null ? 0 : request.getProtocolVersion());
            long now = clock.currentTimeMillis();
            GossipMessage incoming = ClusterProtoMapper.gossipFromProto(request);
            swimRuntime.handleGossip(incoming, now);
            GossipMessage reply = swimRuntime.gossipMessage(now);
            GossipResponse.Builder builder = GossipResponse.newBuilder();
            if (reply.sender() != null) {
                builder.setSender(ClusterProtoMapper.toProto(reply.sender()));
            }
            for (MemberState state : reply.members()) {
                builder.addMembers(ClusterProtoMapper.toProto(state));
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (RegistryException unsupported) {
            responseObserver.onError(statusError(unsupported.code(), messageOf(unsupported)));
        } catch (RuntimeException failure) {
            responseObserver.onError(statusError(ErrorCode.INTERNAL, messageOf(failure)));
        }
    }

    /**
     * 接收对端 {@code ClusterSync} 双向流：逐帧处理 epoch 通告与变更批次并回 {@link SyncAck}。
     * <p>
     * 关键语义：
     * <ul>
     *   <li>epoch 通告帧被拒绝（回退）时，本帧返回 {@code EPOCH_ROLLBACK} 且不应用后续批次；</li>
     *   <li>批次应用后若汇总结果 {@code needSnapshot=true}（截断或缺口溢出），立即调用
     *       {@link ApSyncCoordinator#requestSnapshot(String, ServiceKey, String)} 登记快照对齐；</li>
     *   <li>单帧解析/处理异常隔离为 ack 错误码，不断开整条流，避免一个坏帧影响后续批次。</li>
     * </ul>
     */
    @Override
    public StreamObserver<SyncFrame> clusterSync(final StreamObserver<SyncAck> responseObserver) {
        return new StreamObserver<SyncFrame>() {
            @Override
            public void onNext(SyncFrame frame) {
                ErrorCode code = ErrorCode.OK;
                String message = "";
                try {
                    // 协议版本校验：单帧拒绝并返回 ack 错误码，不关闭整条流。
                    requireSupportedVersion(frame == null ? 0 : frame.getProtocolVersion());
                    if (frame.hasEpochAnnounce()) {
                        EpochAnnouncement announcement =
                                ClusterProtoMapper.epochAnnouncementFromProto(frame.getEpochAnnounce());
                        EpochRegistry.AnnounceDecision decision = epochRegistry.announce(
                                announcement.nodeId(), announcement.apEpoch());
                        if (!decision.accepted()) {
                            code = decision.code();
                            message = decision.message();
                        } else {
                            for (ServiceKey serviceKey : engine.serviceKeys()) {
                                coordinator.resetForNewEpoch(announcement.nodeId(), serviceKey,
                                        announcement.apEpoch());
                            }
                        }
                    }
                    if (code == ErrorCode.OK) {
                        for (ChangeBatch protoBatch : frame.getBatchesList()) {
                            SyncBatch batch = ClusterProtoMapper.syncBatchFromProto(protoBatch);
                            ApSyncCoordinator.BatchReceiveOutcome outcome = coordinator.receiveBatch(batch);
                            if (outcome.needSnapshot()) {
                                // 对端批次被截断或缓冲溢出：登记快照对齐，由同步调度线程拉取内部快照。
                                coordinator.requestSnapshot(batch.sourceNodeId(), batch.serviceKey(),
                                        "cluster sync need snapshot");
                            }
                        }
                    }
                } catch (RegistryException unsupported) {
                    code = unsupported.code();
                    message = messageOf(unsupported);
                } catch (IllegalArgumentException invalid) {
                    code = ErrorCode.INVALID_ARGUMENT;
                    message = messageOf(invalid);
                } catch (RuntimeException failure) {
                    code = ErrorCode.INTERNAL;
                    message = messageOf(failure);
                }
                sendAck(responseObserver, code, message);
            }

            @Override
            public void onError(Throwable t) {
                // 对端取消/断开：无需额外处理，流已终止。
            }

            @Override
            public void onCompleted() {
                try {
                    responseObserver.onCompleted();
                } catch (RuntimeException ignored) {
                    // 对端已提前关闭响应流时忽略。
                }
            }
        };
    }

    /**
     * 区间增量拉取：从本节点源变更日志返回 {@code (from_seq_exclusive, to_seq_inclusive]} 区间事件。
     * <p>
     * 分支语义：
     * <ul>
     *   <li>source_node_id 不是本节点：返回 truncated 空批次，促使对端改为快照对齐；</li>
     *   <li>请求 epoch 与本节点当前 epoch 不一致：返回携带本节点最新 epoch 的 truncated 空批次，
     *       协调器检测到 epoch 差异会立即升级快照；</li>
     *   <li>区间起点已被截断（{@code fromExclusive < prunedThroughSeq}）：原样透传 truncated 与水位；</li>
     *   <li>正常情况：按 max_count 与 to_seq_inclusive 过滤后返回单个批次。</li>
     * </ul>
     */
    @Override
    public void pullChanges(PullChangesRequest request, StreamObserver<ChangeBatch> responseObserver) {
        try {
            if (request == null) {
                responseObserver.onError(statusError(ErrorCode.INVALID_ARGUMENT, "request is required"));
                return;
            }
            requireSupportedVersion(request.getProtocolVersion());
            ServiceKey serviceKey = ProtoConverter.fromProto(request.getServiceKey());
            long localEpoch = engine.localEpoch();
            // 条件 1：对端请求的 source 不是本节点，或 epoch 与本节点当前流不一致 → 促升级快照。
            boolean sourceMismatch = !engine.localSourceNodeId().equals(request.getSourceNodeId());
            boolean epochMismatch = request.getEpoch() != localEpoch;
            if (sourceMismatch || epochMismatch) {
                ChangeBatch truncated = ChangeBatch.newBuilder()
                        .setSourceNodeId(engine.localSourceNodeId())
                        .setEpoch(localEpoch)
                        .setServiceKey(ProtoConverter.toProto(serviceKey))
                        .setTruncated(true)
                        .build();
                responseObserver.onNext(truncated);
                responseObserver.onCompleted();
                return;
            }
            int maxCount = request.getMaxCount() > 0 ? request.getMaxCount() : config.clusterSyncBatchMaxEvents();
            // 拉取源变更日志：pull 内部已按 maxCount 截断，并检测起点是否已被裁剪。
            com.meepio.middleware.weaver.ap.core.changelog.OriginChangeLog.PullResult pull =
                    engine.pullOrigin(serviceKey, request.getFromSeqExclusive(), maxCount);
            List<ChangeEvent> events = new ArrayList<ChangeEvent>();
            long toSeq = request.getToSeqInclusive();
            for (ChangeEvent event : pull.events()) {
                // to_seq_inclusive > 0 时只返回不超过上界的事件；0 表示不设上界。
                if (toSeq > 0L && event.seq() > toSeq) {
                    break;
                }
                events.add(event);
                if (events.size() >= maxCount) {
                    break;
                }
            }
            SyncBatch batch = new SyncBatch(engine.localSourceNodeId(), localEpoch, serviceKey, events,
                    pull.truncated(), pull.oldestSeq(), pull.latestSeq(), pull.prunedThroughSeq());
            responseObserver.onNext(ClusterProtoMapper.toProto(batch));
            responseObserver.onCompleted();
        } catch (RegistryException unsupported) {
            sendSingleBatchError(responseObserver, unsupported.code(), messageOf(unsupported));
        } catch (IllegalArgumentException invalid) {
            sendSingleBatchError(responseObserver, ErrorCode.INVALID_ARGUMENT, messageOf(invalid));
        } catch (RuntimeException failure) {
            sendSingleBatchError(responseObserver, ErrorCode.INTERNAL, messageOf(failure));
        }
    }

    /**
     * 拉取内部 AP 快照：捕获 → 确定性序列化 → 生成整包 checksum → 按配置分片流式下发。
     * <p>
     * 快照捕获在 AP 分片锁内做 O(1) 不可变视图引用切换，序列化与分片发送全部在锁外执行，
     * 不阻塞 AP 写路径。{@code source_node_id} 非空时只导出该 source 的贡献切片，
     * 用于 epoch 切换/bootstrap 的单源对齐。
     */
    @Override
    public void fetchInternalSnapshot(FetchInternalSnapshotRequest request,
                                      StreamObserver<InternalSnapshotChunk> responseObserver) {
        try {
            if (request == null) {
                responseObserver.onError(statusError(ErrorCode.INVALID_ARGUMENT, "request is required"));
                return;
            }
            requireSupportedVersion(request.getProtocolVersion());
            ServiceKey serviceKey = ProtoConverter.fromProto(request.getServiceKey());
            String sourceNodeId = request.getSourceNodeId();
            InternalApSnapshot snapshot = (sourceNodeId == null || sourceNodeId.isEmpty())
                    ? engine.captureInternalSnapshot(serviceKey)
                    : engine.captureInternalSnapshotForSource(serviceKey, sourceNodeId);
            // 确定性序列化 + 整包 SHA-256，作为所有分片共享的校验依据。
            byte[] payload = StableSerializer.serialize(ClusterProtoMapper.toProto(snapshot));
            String checksum = StableSerializer.sha256Hex(payload);
            int chunkSize = Math.max(1, config.snapshotChunkBytes());
            int chunkCount = payload.length == 0 ? 1 : (payload.length + chunkSize - 1) / chunkSize;
            String snapshotId = UUID.randomUUID().toString();
            com.meepio.middleware.weaver.proto.ServiceKey protoServiceKey = ProtoConverter.toProto(serviceKey);
            for (int index = 0; index < chunkCount; index++) {
                int offset = index * chunkSize;
                int length = Math.min(chunkSize, payload.length - offset);
                InternalSnapshotChunk chunk = InternalSnapshotChunk.newBuilder()
                        .setServiceKey(protoServiceKey)
                        .setSnapshotId(snapshotId)
                        .setChunkIndex(index)
                        .setChunkCount(chunkCount)
                        .setChecksum(checksum)
                        .setPayload(ByteString.copyFrom(payload, offset, length))
                        .build();
                responseObserver.onNext(chunk);
            }
            responseObserver.onCompleted();
        } catch (RegistryException unsupported) {
            responseObserver.onError(statusError(unsupported.code(), messageOf(unsupported)));
        } catch (IllegalArgumentException invalid) {
            responseObserver.onError(statusError(ErrorCode.INVALID_ARGUMENT, messageOf(invalid)));
        } catch (RuntimeException failure) {
            responseObserver.onError(statusError(ErrorCode.INTERNAL, messageOf(failure)));
        }
    }

    /**
     * 服务摘要：捕获内部快照 → 计算摘要 → 提取 anchor 向量与最大截断水位 → 返回。
     * <p>
     * M1 阶段 CP 未接入，{@code cpRev} 固定为 0；摘要用于对端发现静默丢事件/墓碑差异并触发修复。
     */
    @Override
    public void serviceDigest(ServiceDigestRequest request, StreamObserver<ServiceDigestResponse> responseObserver) {
        // 提前保存已解析的服务键，失败响应可回带原始服务标识，避免空键占位。
        ServiceKey serviceKey = null;
        try {
            if (request == null) {
                responseObserver.onError(statusError(ErrorCode.INVALID_ARGUMENT, "request is required"));
                return;
            }
            requireSupportedVersion(request.getProtocolVersion());
            serviceKey = ProtoConverter.fromProto(request.getServiceKey());
            InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);
            String digest = ServiceDigestCalculator.digest(snapshot);
            Map<String, SourceAnchor> anchors = new LinkedHashMap<String, SourceAnchor>();
            long maxPrunedThroughSeq = 0L;
            for (Map.Entry<String, SourceAnchor> entry : snapshot.anchors().entries()) {
                anchors.put(entry.getKey(), entry.getValue());
                maxPrunedThroughSeq = Math.max(maxPrunedThroughSeq, entry.getValue().prunedThroughSeq());
            }
            ServiceDigestResult result = ServiceDigestResult.success(serviceKey, digest, snapshot.apRev(),
                    0L, anchors, maxPrunedThroughSeq);
            responseObserver.onNext(ClusterProtoMapper.toProto(result));
            responseObserver.onCompleted();
        } catch (RegistryException unsupported) {
            respondDigestError(responseObserver, serviceKey, unsupported.code(), messageOf(unsupported));
        } catch (IllegalArgumentException invalid) {
            respondDigestError(responseObserver, serviceKey, ErrorCode.INVALID_ARGUMENT, messageOf(invalid));
        } catch (RuntimeException failure) {
            respondDigestError(responseObserver, serviceKey, ErrorCode.INTERNAL, messageOf(failure));
        }
    }

    // ---------------------------------------------------------------------
    // 内部辅助
    // ---------------------------------------------------------------------

    /**
     * 校验内部 RPC 协议版本：0 视为旧节点按兼容处理，高于服务端当前版本返回
     * {@link ErrorCode#UNSUPPORTED_VERSION}，保证滚动升级期间新旧节点可安全共存。
     *
     * @param requestedVersion 请求携带的协议版本
     */
    private void requireSupportedVersion(int requestedVersion) {
        if (requestedVersion > config.protocolVersion()) {
            throw new RegistryException(ErrorCode.UNSUPPORTED_VERSION,
                    "unsupported protocol version: " + requestedVersion);
        }
    }

    /** 回应 epoch 通告：统一经 mapper 转换并结束流；写回异常（客户端已取消）被隔离。 */
    private static void respondAnnouncement(StreamObserver<AnnounceEpochResponse> responseObserver,
                                            EpochAnnounceAck ack) {
        try {
            responseObserver.onNext(ClusterProtoMapper.toProto(ack));
            responseObserver.onCompleted();
        } catch (RuntimeException ignored) {
            // 对端已取消调用，忽略写回异常。
        }
    }

    /** 回应摘要：失败响应携带错误码与说明；写回异常被隔离。 */
    private static void respondDigestError(StreamObserver<ServiceDigestResponse> responseObserver,
                                           ServiceKey serviceKey, ErrorCode code, String message) {
        try {
            // 请求键非法时使用固定占位键，保证失败响应仍可编码。
            ServiceKey key = serviceKey == null ? INVALID_SERVICE_KEY : serviceKey;
            ServiceDigestResult failure = ServiceDigestResult.failure(key, code, message);
            responseObserver.onNext(ClusterProtoMapper.toProto(failure));
            responseObserver.onCompleted();
        } catch (RuntimeException ignored) {
            // 写回失败不再抛出。
        }
    }

    /** PullChanges 错误处理：记录流错误；非法参数在服务端属于协议错误，直接以 gRPC 状态终止流。 */
    private static void sendSingleBatchError(StreamObserver<ChangeBatch> responseObserver, ErrorCode code,
                                             String message) {
        try {
            responseObserver.onError(statusError(code, message));
        } catch (RuntimeException ignored) {
            // 对端已取消。
        }
    }

    /** 写出 SyncAck；对端关闭流后忽略。 */
    private static void sendAck(StreamObserver<SyncAck> responseObserver, ErrorCode code, String message) {
        try {
            responseObserver.onNext(SyncAck.newBuilder()
                    .setCode(GrpcErrorMapper.toProto(code))
                    .setMessage(message == null ? "" : message)
                    .build());
        } catch (RuntimeException ignored) {
            // 响应流已关闭：等待 onError/onCompleted 收尾。
        }
    }

    /** 构造携带 UNAVAILABLE + 说明的 Ping 失败响应。 */
    private static PingResponse pingError(String message) {
        return pingError(ErrorCode.UNAVAILABLE, message);
    }

    /** 构造携带指定错误码与说明的 Ping 失败响应。 */
    private static PingResponse pingError(ErrorCode code, String message) {
        return PingResponse.newBuilder()
                .setCode(GrpcErrorMapper.toProto(code))
                .setMessage(message == null ? "" : message)
                .build();
    }

    /** 通过权威错误码映射构造 gRPC 运行时异常。 */
    private static RuntimeException statusError(ErrorCode code, String message) {
        return GrpcErrorMapper.toStatus(ErrorInfo.of(code, message == null ? "" : message)).asRuntimeException();
    }

    /** 异常信息归一化，避免 null message 触发 NPE。 */
    private static String messageOf(Throwable throwable) {
        if (throwable == null) {
            return "";
        }
        String message = throwable.getMessage();
        return message == null ? throwable.getClass().getSimpleName() : message;
    }
}
