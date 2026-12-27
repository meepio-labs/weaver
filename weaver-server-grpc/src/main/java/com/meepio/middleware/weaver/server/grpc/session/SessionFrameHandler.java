package com.meepio.middleware.weaver.server.grpc.session;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.api.HelloResult;
import com.meepio.middleware.weaver.ap.core.api.HeartbeatResult;
import com.meepio.middleware.weaver.ap.core.instance.RegisterOutcome;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.proto.Capability;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.Close;
import com.meepio.middleware.weaver.proto.Deregister;
import com.meepio.middleware.weaver.proto.DeregisterAck;
import com.meepio.middleware.weaver.proto.ErrorFrame;
import com.meepio.middleware.weaver.proto.Heartbeat;
import com.meepio.middleware.weaver.proto.HeartbeatAck;
import com.meepio.middleware.weaver.proto.Hello;
import com.meepio.middleware.weaver.proto.HelloAck;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.PushMode;
import com.meepio.middleware.weaver.proto.Register;
import com.meepio.middleware.weaver.proto.RegisterAck;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import com.meepio.middleware.weaver.server.grpc.policy.DataPlanePolicyGuard;
import com.meepio.middleware.weaver.server.grpc.policy.PolicyDecision;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * {@code OpenSession} 双向流的服务端帧处理器：把一条客户端会话连接上的 Hello/Register/
 * Deregister/Heartbeat/Close 帧翻译为 {@link ApEngine} 调用，并回写对应的 ServerFrame。
 * <p>
 * 协议语义约束（与设计基线 §6 / §20.3 对齐）：
 * <ul>
 *   <li><strong>Hello 必须先于一切业务帧</strong>：未 Hello 的 Register/Deregister/Heartbeat 返回 INVALID_ARGUMENT；</li>
 *   <li><strong>重复 Hello</strong>：同一流只允许一次 Hello，重复返回 ErrorFrame INVALID_ARGUMENT 并结束流；</li>
 *   <li><strong>resume 失败</strong>：直接沿用 {@link ApEngine#hello} 的统一语义——新建会话、
 *       {@code resumed=false}、整体 {@code code=OK}，绝不返回 SESSION_NOT_FOUND；</li>
 *   <li><strong>批量注册部分成功</strong>：逐实例返回 {@link InstanceAck}，非法条目单独失败不影响同批合法条目；
 *       批次超过 {@code maxRegisterBatch} 整帧拒绝；</li>
 *   <li><strong>Close 与断流差异</strong>：显式 Close 立即按 {@code CLIENT_CLOSE} 条件删除全部临时实例，
 *       不进入宽限期；流断开（onCompleted/onError）只标记 DISCONNECTED 开启宽限期；</li>
 *   <li><strong>心跳纯续租</strong>：只回传服务端已不认识的缺失实例键，不产生任何变更事件。</li>
 * </ul>
 * 并发：gRPC 保证单个 StreamObserver 的回调串行，这里仍用 synchronized 兜底并保证响应的严格顺序。
 */
public final class SessionFrameHandler implements StreamObserver<ClientFrame> {
    /** AP 状态机门面：会话、注册、注销、心跳、显式关闭全部委托给它。 */
    private final ApEngine engine;
    /** 全局配置：心跳/租约/宽限期/maxRegisterBatch 等参数来自这里。 */
    private final RegistryConfig config;
    /** 下游响应观察者：服务端帧在此 onNext；显式 Close 或异常时负责结束流。 */
    private final StreamObserver<ServerFrame> responseObserver;
    /** 数据面策略守卫（命名空间启停/本地配额）；null 表示未启用 CP 策略。 */
    private final DataPlanePolicyGuard policyGuard;
    /** 当前流绑定的会话 ID；Hello 成功前为 null。 */
    private String sessionId;
    /** 是否已完成 Hello 握手（当前流已绑定会话）。 */
    private boolean established;
    /** 是否已显式 Close 或被终结；终结后断流回调不再触发 disconnectSession。 */
    private boolean closed;
    /** 是否已经调用过 responseObserver.onCompleted，保证流结束回调幂等。 */
    private boolean streamEnded;

    /**
     * 构造会话帧处理器（一条客户端连接对应一个 handler 实例）。
     *
     * @param engine           AP 状态机门面
     * @param config           全局配置
     * @param responseObserver 下游响应观察者（不能为空）
     */
    public SessionFrameHandler(ApEngine engine, RegistryConfig config, StreamObserver<ServerFrame> responseObserver) {
        this(engine, config, responseObserver, null);
    }

    /**
     * 构造带数据面策略守卫的会话帧处理器。
     *
     * @param engine           AP 状态机门面
     * @param config           全局配置
     * @param responseObserver 下游响应观察者（不能为空）
     * @param policyGuard      数据面策略守卫，可为 null（不执行命名空间/配额校验）
     */
    public SessionFrameHandler(ApEngine engine, RegistryConfig config, StreamObserver<ServerFrame> responseObserver,
                               DataPlanePolicyGuard policyGuard) {
        this.engine = engine;
        this.config = config;
        this.responseObserver = responseObserver;
        this.policyGuard = policyGuard;
    }

    /**
     * 处理一帧客户端消息：按 oneof 分支路由到对应处理器，统一异常边界。
     * <p>
     * 异常映射统一走 {@link GrpcErrorMapper} 对应的错误码语义，不手写状态码：
     * {@link RegistryException} 保留业务错误码；{@link IllegalArgumentException} 归一化为 INVALID_ARGUMENT；
     * 其他运行时异常兜底为 INTERNAL。
     */
    @Override
    public synchronized void onNext(ClientFrame frame) {
        if (frame == null) {
            sendErrorAndClose(ErrorCode.INVALID_ARGUMENT, "client frame is required");
            return;
        }
        switch (frame.getPayloadCase()) {
            case HELLO:
                handleHello(frame.getHello());
                break;
            case REGISTER_REQ:
                handleRegister(frame.getRegisterReq());
                break;
            case DEREGISTER_REQ:
                handleDeregister(frame.getDeregisterReq());
                break;
            case HEARTBEAT_REQ:
                handleHeartbeat(frame.getHeartbeatReq());
                break;
            case CLOSE:
                handleClose(frame.getClose());
                break;
            case PAYLOAD_NOT_SET:
            default:
                sendError(ErrorCode.INVALID_ARGUMENT, "unknown client frame payload");
                break;
        }
    }

    /**
     * 客户端流异常关闭回调：按 fast path 会话断流语义开启宽限期（DISCONNECTED），
     * 由会话表在宽限期到期后条件删除临时实例；显式 Close 后不再重复触发。
     */
    @Override
    public synchronized void onError(Throwable t) {
        if (!streamEnded) {
            streamEnded = true;
            disconnectIfNeeded();
        }
    }

    /** 客户端正常结束请求流回调：与异常关闭一致，走断流宽限期（除非已显式 Close）。 */
    @Override
    public synchronized void onCompleted() {
        if (!streamEnded) {
            streamEnded = true;
            disconnectIfNeeded();
        }
    }

    /** @return 当前流绑定的会话 ID；未 Hello 或已 Close 时返回 null（测试/诊断用） */
    public synchronized String sessionId() {
        return sessionId;
    }

    /**
     * Hello / Resume 握手：
     * <ol>
     *   <li>重复 Hello 或协议版本高于服务端 -> 返回 ErrorFrame 并结束流；</li>
     *   <li>调用 {@link ApEngine#hello}：resume 失败由引擎统一降级为新建会话，resumed=false；</li>
     *   <li>回写 HelloAck：携带完整会话参数、心跳周期、TTL、宽限期、推送模式与服务端能力。</li>
     * </ol>
     */
    private void handleHello(Hello hello) {
        if (established) {
            sendErrorAndClose(ErrorCode.INVALID_ARGUMENT, "session already established");
            return;
        }
        // protocol_version=0 视为旧客户端缺省值按兼容处理；高于服务端版本直接拒绝。
        if (hello.getProtocolVersion() > config.protocolVersion()) {
            sendErrorAndClose(ErrorCode.UNSUPPORTED_VERSION,
                    "unsupported protocol version: " + hello.getProtocolVersion());
            return;
        }
        try {
            String resumeSessionId = emptyToNull(hello.getResumeSessionId());
            String resumeToken = emptyToNull(hello.getResumeToken());
            HelloResult result = engine.hello(resumeSessionId, resumeToken);
            SessionInfo session = result.session();
            this.sessionId = session.sessionId();
            this.established = true;
            HelloAck ack = HelloAck.newBuilder()
                    .setSessionId(session.sessionId())
                    .setResumeToken(session.resumeToken())
                    .setResumed(result.resumed())
                    .setHeartbeatIntervalMs(toInt(config.heartbeatIntervalMs()))
                    .setTtlMs(toInt(config.sessionTtlMs()))
                    .setGraceMs(toInt(config.disconnectGraceMs()))
                    .setMaxInstancesPerSession(config.maxInstancesPerSession())
                    .addCapabilities(Capability.BATCH_HEARTBEAT)
                    .setPushMode(PushMode.SNAPSHOT_ONLY)
                    .setMaxRegisterBatch(config.maxRegisterBatch())
                    .setCode(com.meepio.middleware.weaver.proto.ErrorCode.OK)
                    .setMessage("")
                    .build();
            responseObserver.onNext(ServerFrame.newBuilder().setHelloAck(ack).build());
        } catch (RegistryException e) {
            sendErrorAndClose(e.code(), e.error().message());
        } catch (RuntimeException e) {
            sendErrorAndClose(ErrorCode.INTERNAL, errorMessage(e));
        }
    }

    /**
     * 批量注册处理：
     * <ol>
     *   <li>未 Hello 或批次超限时直接整帧拒绝；</li>
     *   <li>逐条转换 proto 注册载荷：非法条目生成独立的 accepted=false 回执，合法条目经过数据面策略守卫
     *       （命名空间启停/本地配额）校验，被拒绝条目返回 PERMISSION_DENIED/QUOTA_EXCEEDED 回执；</li>
     *   <li>通过策略的条目批量交给引擎；</li>
     *   <li>引擎返回逐实例结果后，按原请求顺序填回 RegisterAck（部分成功合法）；</li>
     *   <li>会话过期/不存在等会话级错误返回 ErrorFrame 并结束流。</li>
     * </ol>
     */
    private void handleRegister(Register register) {
        if (!requireEstablished()) {
            return;
        }
        int count = register.getInstancesCount();
        if (count > config.maxRegisterBatch()) {
            sendError(ErrorCode.INVALID_ARGUMENT,
                    "batch size " + count + " exceeds max_register_batch " + config.maxRegisterBatch());
            return;
        }
        InstanceAck[] results = new InstanceAck[count];
        List<InstanceRegistration> validRegistrations = new ArrayList<InstanceRegistration>();
        List<Integer> validIndexes = new ArrayList<Integer>();
        for (int i = 0; i < count; i++) {
            com.meepio.middleware.weaver.proto.InstanceRegistration protoRegistration = register.getInstances(i);
            try {
                validRegistrations.add(ProtoConverter.fromProto(protoRegistration));
                validIndexes.add(i);
            } catch (IllegalArgumentException invalid) {
                results[i] = failedAck(protoRegistration, ErrorCode.INVALID_ARGUMENT,
                        invalid.getMessage() == null ? "invalid instance registration" : invalid.getMessage());
            }
        }
        if (policyGuard != null && !validRegistrations.isEmpty()) {
            List<PolicyDecision> decisions = policyGuard.checkRegistrations(validRegistrations);
            List<InstanceRegistration> allowedRegistrations = new ArrayList<InstanceRegistration>();
            List<Integer> allowedIndexes = new ArrayList<Integer>();
            for (int j = 0; j < validRegistrations.size(); j++) {
                PolicyDecision decision = decisions.get(j);
                int originalIndex = validIndexes.get(j);
                if (decision.allowed()) {
                    allowedRegistrations.add(validRegistrations.get(j));
                    allowedIndexes.add(originalIndex);
                } else {
                    results[originalIndex] = failedAck(register.getInstances(originalIndex),
                            decision.code(), decision.message());
                }
            }
            validRegistrations = allowedRegistrations;
            validIndexes = allowedIndexes;
        }
        List<RegisterOutcome> outcomes;
        try {
            outcomes = validRegistrations.isEmpty()
                    ? Collections.<RegisterOutcome>emptyList()
                    : engine.register(sessionId, validRegistrations);
        } catch (RegistryException e) {
            sendErrorAndCloseIfSessionFatal(e.code(), e.error().message());
            return;
        } catch (RuntimeException e) {
            sendErrorAndClose(ErrorCode.INTERNAL, errorMessage(e));
            return;
        }
        for (int j = 0; j < outcomes.size(); j++) {
            int index = validIndexes.get(j);
            RegisterOutcome outcome = outcomes.get(j);
            InstanceRecord record = outcome.record();
            results[index] = InstanceAck.newBuilder()
                    .setKey(ProtoConverter.toProto(record.key()))
                    .setAccepted(true)
                    .setCode(com.meepio.middleware.weaver.proto.ErrorCode.OK)
                    .setMessage(outcomeMessage(outcome))
                    .setInstanceId(record.instanceId() == null ? "" : record.instanceId())
                    .build();
        }
        RegisterAck.Builder ack = RegisterAck.newBuilder().setRequestId(safe(register.getRequestId()));
        for (InstanceAck result : results) {
            ack.addResults(result);
        }
        responseObserver.onNext(ServerFrame.newBuilder().setRegisterAck(ack.build()).build());
    }

    /**
     * 主动注销处理：逐实例调用引擎条件删除（校验会话归属与归属版本）。
     * 删除成功返回 accepted=true；未找到/不归属返回 accepted=false + INVALID_ARGUMENT（协议无 NOT_FOUND 错误码）。
     */
    private void handleDeregister(Deregister deregister) {
        if (!requireEstablished()) {
            return;
        }
        DeregisterAck.Builder ack = DeregisterAck.newBuilder().setRequestId(safe(deregister.getRequestId()));
        for (int i = 0; i < deregister.getInstanceKeysCount(); i++) {
            com.meepio.middleware.weaver.proto.InstanceKey protoKey = deregister.getInstanceKeys(i);
            InstanceAck.Builder item = InstanceAck.newBuilder().setKey(protoKey);
            try {
                InstanceKey key = ProtoConverter.fromProto(protoKey);
                InstanceRecord tombstone = engine.deregister(sessionId, key);
                if (tombstone != null) {
                    item.setAccepted(true)
                            .setCode(com.meepio.middleware.weaver.proto.ErrorCode.OK)
                            .setMessage("deregistered")
                            .setInstanceId(tombstone.instanceId() == null ? "" : tombstone.instanceId());
                } else {
                    item.setAccepted(false)
                            .setCode(com.meepio.middleware.weaver.proto.ErrorCode.INVALID_ARGUMENT)
                            .setMessage("not owned or not found");
                }
            } catch (RegistryException e) {
                sendErrorAndCloseIfSessionFatal(e.code(), e.error().message());
                return;
            } catch (IllegalArgumentException invalid) {
                item.setAccepted(false)
                        .setCode(com.meepio.middleware.weaver.proto.ErrorCode.INVALID_ARGUMENT)
                        .setMessage(invalid.getMessage() == null ? "invalid instance key" : invalid.getMessage());
            }
            ack.addResults(item.build());
        }
        responseObserver.onNext(ServerFrame.newBuilder().setDeregisterAck(ack.build()).build());
    }

    /**
     * 批量心跳处理：把实例键列表交给引擎刷新本地租约，回写缺失实例键列表。
     * 心跳是纯续租，不产生任何 AP 变更事件，也不会触发推送。
     */
    private void handleHeartbeat(Heartbeat heartbeat) {
        if (!requireEstablished()) {
            return;
        }
        List<InstanceKey> keys = new ArrayList<InstanceKey>(heartbeat.getInstanceKeysCount());
        for (int i = 0; i < heartbeat.getInstanceKeysCount(); i++) {
            try {
                keys.add(ProtoConverter.fromProto(heartbeat.getInstanceKeys(i)));
            } catch (IllegalArgumentException invalid) {
                sendError(ErrorCode.INVALID_ARGUMENT,
                        invalid.getMessage() == null ? "invalid instance key" : invalid.getMessage());
                return;
            }
        }
        try {
            HeartbeatResult result = engine.heartbeat(sessionId, keys);
            HeartbeatAck.Builder ack = HeartbeatAck.newBuilder()
                    .setRequestId(safe(heartbeat.getRequestId()));
            for (InstanceKey missing : result.missingInstanceKeys()) {
                ack.addMissingInstanceKeys(ProtoConverter.toProto(missing));
            }
            responseObserver.onNext(ServerFrame.newBuilder().setHeartbeatAck(ack.build()).build());
        } catch (RegistryException e) {
            sendErrorAndCloseIfSessionFatal(e.code(), e.error().message());
        } catch (RuntimeException e) {
            sendErrorAndClose(ErrorCode.INTERNAL, errorMessage(e));
        }
    }

    /**
     * 显式 Close：立即按 CLIENT_CLOSE 条件删除会话名下全部临时实例并结束流。
     * 该路径不进入宽限期，与断流触发的 disconnectSession 严格区分。
     */
    private void handleClose(Close close) {
        if (!established) {
            sendErrorAndClose(ErrorCode.INVALID_ARGUMENT, "hello is required before close");
            return;
        }
        try {
            engine.closeSession(sessionId);
        } catch (RegistryException e) {
            sendErrorAndCloseIfSessionFatal(e.code(), e.error().message());
            return;
        } catch (RuntimeException e) {
            sendErrorAndClose(ErrorCode.INTERNAL, errorMessage(e));
            return;
        }
        markClosed();
        streamEnded = true;
        completeStreamQuietly();
    }

    /** 校验已 Hello；未握手时回 ErrorFrame 并结束流（流在无会话状态下不可继续使用）。 */
    private boolean requireEstablished() {
        if (established) {
            return true;
        }
        sendErrorAndClose(ErrorCode.INVALID_ARGUMENT, "hello is required before this frame");
        return false;
    }

    /** 构造单条失败注册回执：尽量保留可解析的实例键，非法键字段留空。 */
    private static InstanceAck failedAck(com.meepio.middleware.weaver.proto.InstanceRegistration registration,
                                         ErrorCode code, String message) {
        InstanceAck.Builder builder = InstanceAck.newBuilder()
                .setAccepted(false)
                .setCode(GrpcErrorMapper.toProto(code))
                .setMessage(safe(message));
        try {
            InstanceRegistration domain = ProtoConverter.fromProto(registration);
            builder.setKey(ProtoConverter.toProto(domain.instanceKey()));
        } catch (IllegalArgumentException ignored) {
            // 注册载荷本身非法（如 serviceKey 缺失、port 越界）：key 字段保持未设置。
        }
        return builder.build();
    }

    /** 将注册结果映射为回执消息，便于 SDK 日志区分幂等命中与元数据更新。 */
    private static String outcomeMessage(RegisterOutcome outcome) {
        if (outcome.idempotent()) {
            return "idempotent";
        }
        if (outcome.metadataUpdated()) {
            return "metadata_updated";
        }
        return "registered";
    }

    /** 发送成功响应帧；同步方法内调用，保证与入站帧处理顺序一致。 */
    private void sendFrame(ServerFrame frame) {
        responseObserver.onNext(frame);
    }

    /**
     * 发送 ErrorFrame（不结束流），错误码通过 {@link GrpcErrorMapper} 统一转换。
     * 可重试标记直接取自权威 {@link ErrorCode#retryable()}。
     */
    private void sendError(ErrorCode code, String message) {
        ErrorFrame error = ErrorFrame.newBuilder()
                .setCode(GrpcErrorMapper.toProto(code))
                .setMessage(safe(message))
                .setRetryable(code.retryable())
                .build();
        sendFrame(ServerFrame.newBuilder().setError(error).build());
    }

    /** 发送 ErrorFrame 后结束流（用于协议级/会话级不可恢复错误）。 */
    private void sendErrorAndClose(ErrorCode code, String message) {
        sendError(code, message);
        if (streamEnded) {
            return;
        }
        streamEnded = true;
        if (code == ErrorCode.SESSION_EXPIRED || code == ErrorCode.SESSION_NOT_FOUND) {
            // 会话本身已失效：直接结束绑定，不再触发断流宽限期（避免重置宽限期截止时间）。
            markClosed();
        } else {
            // 协议级错误导致流终结：若已建立会话，按普通断流语义进入宽限期等待客户端重连。
            disconnectIfNeeded();
        }
        completeStreamQuietly();
    }

    /** 结束响应流：onCompleted 抛异常（客户端已断开）时静默忽略，保证服务端状态清理完成。 */
    private void completeStreamQuietly() {
        try {
            responseObserver.onCompleted();
        } catch (RuntimeException ignored) {
            // 客户端可能已先断开，结束流失败不影响服务端清理。
        }
    }

    /** 会话级错误（会话过期/不存在）才结束流；普通参数错误保留连接供 SDK 修正后重试。 */
    private void sendErrorAndCloseIfSessionFatal(ErrorCode code, String message) {
        if (code == ErrorCode.SESSION_EXPIRED || code == ErrorCode.SESSION_NOT_FOUND) {
            sendErrorAndClose(code, message);
        } else {
            sendError(code, message);
        }
    }

    /** 显式关闭后清空会话绑定，并标记 closed，后续断流回调不再触发宽限期逻辑。 */
    private void markClosed() {
        closed = true;
        established = false;
        sessionId = null;
    }

    /** 断流清理：若曾 Hello 且未显式 Close，则通知引擎进入 DISCONNECTED 宽限期。 */
    private void disconnectIfNeeded() {
        if (closed) {
            return;
        }
        if (established && sessionId != null) {
            String current = sessionId;
            // 先置 closed 再调用引擎，避免异常路径重复触发断开清理。
            closed = true;
            established = false;
            sessionId = null;
            try {
                engine.disconnectSession(current);
            } catch (RuntimeException ignored) {
                // 断流清理失败不能抛出到 gRPC 线程池，后续由 TTL 慢扫描兜底。
            }
        } else {
            closed = true;
        }
    }

    /** null 归一化为空串，避免 proto 字符串字段非法 null。 */
    private static String safe(String value) {
        return value == null ? "" : value;
    }

    /** 空串转 null：Hello 的空 resume_session_id / resume_token 表示不带恢复信息。 */
    private static String emptyToNull(String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    /** 配置中的毫秒值转 int（proto uint32）；超过 int 上限时截断为 Integer.MAX_VALUE。 */
    private static int toInt(long value) {
        if (value > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        if (value < 0L) {
            return 0;
        }
        return (int) value;
    }

    /** 提取异常消息，空时回退异常类名，保证 ErrorFrame 消息非空可诊断。 */
    private static String errorMessage(RuntimeException e) {
        String message = e.getMessage();
        return message == null || message.isEmpty() ? e.getClass().getSimpleName() : message;
    }
}
