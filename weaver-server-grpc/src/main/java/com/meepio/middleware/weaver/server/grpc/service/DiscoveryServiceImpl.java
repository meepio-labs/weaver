package com.meepio.middleware.weaver.server.grpc.service;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceListEntry;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.CpReadRequest;
import com.meepio.middleware.weaver.proto.CpReadResponse;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.CpWriteResponse;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.ListServicesRequest;
import com.meepio.middleware.weaver.proto.ListServicesResponse;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceSummary;
import com.meepio.middleware.weaver.proto.SubscribeRequest;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ClientViewProtoMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.CpProtoMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.policy.DataPlanePolicyGuard;
import com.meepio.middleware.weaver.server.grpc.policy.PolicyDecision;
import com.meepio.middleware.weaver.server.grpc.session.SessionFrameHandler;
import com.meepio.middleware.weaver.server.grpc.stream.PushStreamSession;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executor;

/**
 * M1a 版 {@code DiscoveryService} gRPC 服务实现：一次性接通会话帧、订阅推送与主动快照拉取三条客户端链路。
 * <p>
 * 当前已接线能力：
 * <ul>
 *   <li>{@link #openSession}：返回 {@link SessionFrameHandler}，处理 Hello/Register/Deregister/Heartbeat/Close；</li>
 *   <li>{@link #subscribe}：为每条订阅流创建 {@link PushStreamSession}，先发完整基线快照，
 *       后续由 {@link PushDispatcher} 合并窗口后的完整快照驱动；</li>
 *   <li>{@link #fetchServiceSnapshot}：按配置分片大小把当前客户端完整快照切分为 {@link ServiceSnapshotChunk} 流，
 *       供 {@code needSnapshot=true} 或 SDK 主动补齐使用。</li>
 * </ul>
 * M2 控制面（仅当构造时注入 {@link CpControlService} 才启用，否则返回 {@code UNSUPPORTED}）：
 * <ul>
 *   <li>{@link #cpWrite}：协议字段映射为领域入参后交给 CP 服务写入；业务失败通过响应体
 *       {@code ErrorCode} 表达（不是 gRPC 错误），共识/传输失败才映射为 gRPC Status；</li>
 *   <li>{@link #cpRead}：按请求一致性模式执行 CP 读，响应回填实际生效读模式；</li>
 *   <li>{@link #listServices}：合并 AP/CP 服务目录并返回游标分页结果。</li>
 * </ul>
 * <p>
 * 错误映射红线：所有 gRPC 错误必须经 {@link GrpcErrorMapper} 从权威 {@link ErrorInfo} 转换，
 * 不得在本类手写 {@code Status.*} 业务映射。
 * <p>
 * 线程模型：{@code openSession} 的帧处理在 gRPC 回调线程执行（纯内存 AP 操作）；
 * 推送编码与 {@code onNext} 在注入的 {@code pushExecutor} 中串行执行，绝不占用 AP 写线程。
 */
public final class DiscoveryServiceImpl extends DiscoveryServiceGrpc.DiscoveryServiceImplBase {
    /** AP 状态机门面（会话帧处理器使用）。 */
    private final ApEngine engine;
    /** 全局配置（协议版本、注册批次上限、快照分片大小等）。 */
    private final RegistryConfig config;
    /** 订阅注册表：订阅流创建/终止时增删。 */
    private final SubscriptionRegistry subscriptions;
    /** 推送分发引擎：提供即时快照装配。 */
    private final PushDispatcher dispatcher;
    /** 推送发送线程池：隔离流发送与 AP 写路径/分发线程。 */
    private final Executor pushExecutor;
    /** CP 控制面门面，可为 null（表示本节点未启用 CP，相关 RPC 返回 UNSUPPORTED）。 */
    private final CpControlService cpControlService;
    /** 可选节点级指标注册表；null 表示不采集推送流指标。 */
    private final MetricsRegistry metrics;
    /** 数据面策略守卫（命名空间启停/本地配额）；null 表示未启用 CP 策略。 */
    private final DataPlanePolicyGuard policyGuard;

    /**
     * 构造服务实现。
     *
     * @param engine         AP 状态机门面，不能为空
     * @param config         全局配置，不能为空
     * @param subscriptions  订阅注册表，不能为空（必须与 dispatcher 使用的是同一个实例）
     * @param dispatcher     推送分发引擎，不能为空
     * @param pushExecutor   推送发送线程池，不能为空
     */
    public DiscoveryServiceImpl(ApEngine engine, RegistryConfig config, SubscriptionRegistry subscriptions,
                                PushDispatcher dispatcher, Executor pushExecutor) {
        this(engine, config, subscriptions, dispatcher, pushExecutor, null, null);
    }

    /**
     * 构造服务实现（启用 CP 控制面）。
     *
     * @param engine           AP 状态机门面，不能为空
     * @param config           全局配置，不能为空
     * @param subscriptions    订阅注册表，不能为空（必须与 dispatcher 使用的是同一个实例）
     * @param dispatcher       推送分发引擎，不能为空
     * @param pushExecutor     推送发送线程池，不能为空
     * @param cpControlService CP 控制面门面，可为 null（null 时 CpWrite/CpRead/ListServices 返回 UNSUPPORTED）
     */
    public DiscoveryServiceImpl(ApEngine engine, RegistryConfig config, SubscriptionRegistry subscriptions,
                                PushDispatcher dispatcher, Executor pushExecutor,
                                CpControlService cpControlService) {
        this(engine, config, subscriptions, dispatcher, pushExecutor, cpControlService, null);
    }

    /**
     * 构造带指标注册表的服务实现。
     *
     * @param engine           AP 状态机门面，不能为空
     * @param config           全局配置，不能为空
     * @param subscriptions    订阅注册表，不能为空
     * @param dispatcher       推送分发引擎，不能为空
     * @param pushExecutor     推送发送线程池，不能为空
     * @param cpControlService CP 控制面门面，可为 null
     * @param metrics          节点级指标注册表，可为 null
     */
    public DiscoveryServiceImpl(ApEngine engine, RegistryConfig config, SubscriptionRegistry subscriptions,
                                PushDispatcher dispatcher, Executor pushExecutor,
                                CpControlService cpControlService, MetricsRegistry metrics) {
        this(engine, config, subscriptions, dispatcher, pushExecutor, cpControlService, metrics, null);
    }

    /**
     * 全量构造：启用指标注册表与数据面策略守卫。
     *
     * @param engine           AP 状态机门面，不能为空
     * @param config           全局配置，不能为空
     * @param subscriptions    订阅注册表，不能为空
     * @param dispatcher       推送分发引擎，不能为空
     * @param pushExecutor     推送发送线程池，不能为空
     * @param cpControlService CP 控制面门面，可为 null
     * @param metrics          节点级指标注册表，可为 null
     * @param policyGuard      数据面策略守卫（命名空间启停/本地配额），可为 null
     */
    public DiscoveryServiceImpl(ApEngine engine, RegistryConfig config, SubscriptionRegistry subscriptions,
                                PushDispatcher dispatcher, Executor pushExecutor,
                                CpControlService cpControlService, MetricsRegistry metrics,
                                DataPlanePolicyGuard policyGuard) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.config = Objects.requireNonNull(config, "config");
        this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.pushExecutor = Objects.requireNonNull(pushExecutor, "pushExecutor");
        this.cpControlService = cpControlService;
        this.metrics = metrics;
        this.policyGuard = policyGuard;
    }

    /**
     * 建立会话双向流：每条流对应一个独立的 {@link SessionFrameHandler}，
     * 会话 ID 与流隐式绑定（注册帧不携带 session_id）。
     */
    @Override
    public StreamObserver<ClientFrame> openSession(StreamObserver<ServerFrame> responseObserver) {
        return new SessionFrameHandler(engine, config, responseObserver, policyGuard);
    }

    /**
     * 订阅服务视图变化：
     * <ol>
     *   <li>校验服务键与协议版本；</li>
     *   <li>先创建并注册 {@link PushStreamSession}（此时未激活，分发来的更新会暂存）；</li>
     *   <li>通过 {@link PushDispatcher#snapshotFor} 抓取当前完整快照作为基线并激活会话；</li>
     *   <li>绑定取消回调，客户端取消流时自动从注册表移除。</li>
     * </ol>
     * M1 固定快照推送模式：首帧就是完整快照，DELTA 在 M2 并默认关闭。
     */
    @Override
    public void subscribe(SubscribeRequest request, StreamObserver<ServicePush> responseObserver) {
        try {
            ServiceKey serviceKey = requireServiceKey(request.getServiceKey());
            requireSupportedVersion(request.getProtocolVersion());
            enforcePolicy(policyGuard == null ? null : policyGuard.checkSubscription(serviceKey));
            String clusterFilter = request.getCluster();
            PushStreamSession session = new PushStreamSession(UUID.randomUUID().toString(), serviceKey,
                    clusterFilter, responseObserver, subscriptions, config, pushExecutor, metrics);
            // 先注册再抓基线：抓取期间发生的新变更会暂存到 pendingBaseline，激活时取版本更新者。
            subscriptions.add(session);
            try {
                ClientServiceSnapshot baseline = dispatcher.snapshotFor(serviceKey, clusterFilter);
                session.activate(baseline);
            } catch (RuntimeException failure) {
                // 基线装配失败：清理已注册的订阅关系后再按统一错误路径返回。
                session.terminate();
                throw failure;
            }
            session.attachCancelHandler();
        } catch (RegistryException e) {
            responseObserver.onError(GrpcErrorMapper.toStatus(e.error()).asRuntimeException());
        } catch (IllegalArgumentException e) {
            responseObserver.onError(errorStatus(ErrorCode.INVALID_ARGUMENT, e));
        } catch (RuntimeException e) {
            responseObserver.onError(errorStatus(ErrorCode.INTERNAL, e));
        }
    }

    /**
     * 主动拉取完整服务快照：始终返回完整快照分片流（不返回 DELTA）。
     * 客户端在收到 need_snapshot=true 推送帧、摘要校验不一致或本地缓存不可信时调用。
     */
    @Override
    public void fetchServiceSnapshot(FetchServiceSnapshotRequest request,
                                     StreamObserver<ServiceSnapshotChunk> responseObserver) {
        try {
            ServiceKey serviceKey = requireServiceKey(request.getServiceKey());
            requireSupportedVersion(request.getProtocolVersion());
            enforcePolicy(policyGuard == null ? null : policyGuard.checkSnapshotFetch(serviceKey));
            ClientServiceSnapshot snapshot = dispatcher.snapshotFor(serviceKey, request.getCluster());
            List<ServiceSnapshotChunk> chunks = ClientViewProtoMapper.toSnapshotChunks(snapshot,
                    config.snapshotChunkBytes());
            for (ServiceSnapshotChunk chunk : chunks) {
                responseObserver.onNext(chunk);
            }
            responseObserver.onCompleted();
        } catch (RegistryException e) {
            responseObserver.onError(GrpcErrorMapper.toStatus(e.error()).asRuntimeException());
        } catch (IllegalArgumentException e) {
            responseObserver.onError(errorStatus(ErrorCode.INVALID_ARGUMENT, e));
        } catch (RuntimeException e) {
            responseObserver.onError(errorStatus(ErrorCode.INTERNAL, e));
        }
    }

    /**
     * 执行一次 CP 写：把 proto 请求映射为领域入参后调用 {@link CpControlService#write}。
     *
     * <p>错误语义分两层：</p>
     * <ul>
     *   <li>业务失败（参数非法、幂等冲突等）由状态机结果表达，响应 {@code code != OK}，
     *       gRPC 状态仍为 OK，便于客户端读取完整业务结果；</li>
     *   <li>传输/共识失败（非 Leader、超时等）抛 {@link RegistryException}，统一经
     *       {@link GrpcErrorMapper} 映射为可重试的 gRPC 错误。</li>
     * </ul>
     */
    @Override
    public void cpWrite(CpWriteRequest request, StreamObserver<CpWriteResponse> responseObserver) {
        try {
            CpControlService cp = requireCpControlService();
            requireSupportedVersion(request.getProtocolVersion());
            CpWriteOutcome outcome = cp.write(CpProtoMapper.toWriteInput(request));
            CpWriteResult result = outcome.result();
            responseObserver.onNext(CpWriteResponse.newBuilder()
                    .setCode(GrpcErrorMapper.toProto(result.code()))
                    .setMessage(result.message())
                    .setPayload(ByteString.copyFrom(result.payload()))
                    .setCpRev(result.cpRev())
                    .setResourceVersion(result.resourceVersion())
                    .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            respondError(responseObserver, e);
        }
    }

    /**
     * 执行一次 CP 读：按请求的一致性模式读取投影并返回确定性编码载荷。
     *
     * <p>响应 {@code served_consistency} 回填服务端实际生效的读模式，客户端据此判断
     * 本次结果是否强一致（例如 LeaseRead 降级为 ReadIndex 时也以该字段为准）。</p>
     */
    @Override
    public void cpRead(CpReadRequest request, StreamObserver<CpReadResponse> responseObserver) {
        try {
            CpControlService cp = requireCpControlService();
            requireSupportedVersion(request.getProtocolVersion());
            CpReadOutcome outcome = cp.read(CpProtoMapper.toReadInput(request));
            responseObserver.onNext(CpReadResponse.newBuilder()
                    .setCode(GrpcErrorMapper.toProto(ErrorCode.OK))
                    .setPayload(ByteString.copyFrom(outcome.payload()))
                    .setCpRev(outcome.cpRev())
                    .setServedConsistency(CpProtoMapper.toConsistencyMode(outcome.servedConsistency()))
                    .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            respondError(responseObserver, e);
        }
    }

    /**
     * 查询服务目录：合并 AP 活跃服务与 CP 投影服务，返回稳定排序后的游标分页结果。
     */
    @Override
    public void listServices(ListServicesRequest request, StreamObserver<ListServicesResponse> responseObserver) {
        try {
            CpControlService cp = requireCpControlService();
            ListServicesPage page = cp.listServices(CpProtoMapper.toListServicesQuery(request));
            ListServicesResponse.Builder builder = ListServicesResponse.newBuilder()
                    .setNextPageToken(page.nextPageToken());
            for (ServiceListEntry entry : page.entries()) {
                builder.addServices(ServiceSummary.newBuilder()
                        .setServiceKey(CpProtoMapper.toProto(entry.ref()))
                        .setApRev(entry.apRev())
                        .setCpRev(entry.cpRev())
                        .build());
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            respondError(responseObserver, e);
        }
    }

    /**
     * 获取已启用的 CP 控制面门面：未启用时抛 {@link ErrorCode#UNSUPPORTED}（映射为 UNIMPLEMENTED）。
     */
    private CpControlService requireCpControlService() {
        if (cpControlService == null) {
            throw new RegistryException(ErrorCode.UNSUPPORTED, "CP control service is not enabled");
        }
        return cpControlService;
    }

    /**
     * 执行数据面策略结论：拒绝时抛出携带权威错误码的 {@link RegistryException}，由统一错误出口映射。
     *
     * @param decision 策略结论；null 表示未启用策略校验（放行）
     */
    private static void enforcePolicy(PolicyDecision decision) {
        if (decision != null && !decision.allowed()) {
            throw new RegistryException(decision.code(), decision.message());
        }
    }

    /**
     * 统一错误出口：按“业务错误 → 参数错误 → 内部错误”的优先级映射并结束流。
     *
     * @param responseObserver 响应观察者
     * @param failure          捕获到的运行时异常
     */
    private static void respondError(StreamObserver<?> responseObserver, RuntimeException failure) {
        if (failure instanceof RegistryException) {
            responseObserver.onError(GrpcErrorMapper.toStatus(((RegistryException) failure).error())
                    .asRuntimeException());
            return;
        }
        if (failure instanceof IllegalArgumentException) {
            responseObserver.onError(errorStatus(ErrorCode.INVALID_ARGUMENT, failure));
            return;
        }
        responseObserver.onError(errorStatus(ErrorCode.INTERNAL, failure));
    }

    /** 校验并转换服务键：缺字段等非法输入统一抛 IllegalArgumentException 由外层映射 INVALID_ARGUMENT。 */
    private static ServiceKey requireServiceKey(com.meepio.middleware.weaver.proto.ServiceKey protoKey) {
        return ProtoConverter.fromProto(protoKey);
    }

    /**
     * 校验请求协议版本：0 视为旧客户端按兼容处理；高于服务端当前版本返回 UNSUPPORTED_VERSION。
     * 约束：协议版本随请求头携带，用于滚动升级期间新旧版本兼容。
     */
    private void requireSupportedVersion(int requestedVersion) {
        if (requestedVersion > config.protocolVersion()) {
            throw new RegistryException(ErrorCode.UNSUPPORTED_VERSION,
                    "unsupported protocol version: " + requestedVersion);
        }
    }

    /** 用权威错误码构造 gRPC 错误状态（统一通过 GrpcErrorMapper 转换）。 */
    private static RuntimeException errorStatus(ErrorCode code, RuntimeException cause) {
        String message = cause.getMessage();
        if (message == null || message.isEmpty()) {
            message = cause.getClass().getSimpleName();
        }
        return GrpcErrorMapper.toStatus(ErrorInfo.of(code, message)).asRuntimeException();
    }
}
