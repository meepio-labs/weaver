package com.meepio.middleware.weaver.sdk.cp;

import com.google.protobuf.ByteString;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.CpWriteResponse;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.session.SessionManager;
import com.meepio.middleware.weaver.sdk.support.SdkErrors;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;

/**
 * Weaver SDK CP 持久实例写操作管理器。
 *
 * <p>职责边界：</p>
 * <ul>
 *   <li>把 SDK DTO（{@link PersistentInstanceRegistration} / 服务键+端点）转换为 CP 领域模型，
 *       并复用 {@code weaver-cp-codec} 的确定性二进制编码构造 {@code CpWriteRequest}；</li>
 *   <li>通过 {@link SessionManager#cpWrite(CpWriteRequest)} 在当前已建立的 gRPC 连接上发送一元
 *       {@code CpWrite} 请求并等待应答；</li>
 *   <li>把服务端 proto 错误码映射为携带权威错误码的 {@link RegistryException}；成功统一返回
 *       {@link CpWriteAck}。</li>
 * </ul>
 *
 * <p>与 AP 临时实例通道的区别：CP 写不使用 OpenSession 注册帧，不进入 SDK 心跳跟踪与自动补注册；
 * 持久实例的删除需要调用方显式调用删除接口（或由服务端主动探测/运维处理）。</p>
 *
 * <p>线程安全：无可变状态；底层连接获取与请求发送由 {@link SessionManager} 保证线程安全。</p>
 */
public final class CpControlManager {
    /** SDK 选项（protocolVersion 等）。 */
    private final SdkOptions options;
    /** 会话管理器：提供当前可用连接上的 cpWrite 调用。 */
    private final SessionManager sessionManager;

    /**
     * 构造 CP 写操作管理器。
     *
     * @param options        SDK 选项，不能为空
     * @param sessionManager 会话管理器，不能为空
     */
    public CpControlManager(SdkOptions options, SessionManager sessionManager) {
        if (options == null) {
            throw new IllegalArgumentException("options must not be null");
        }
        if (sessionManager == null) {
            throw new IllegalArgumentException("sessionManager must not be null");
        }
        this.options = options;
        this.sessionManager = sessionManager;
    }

    /**
     * 写入（创建或更新）一个 CP 持久实例。
     *
     * @param instance       持久实例注册请求，不能为空
     * @param idempotencyKey 幂等键，可为 null/空串（不启用幂等去重）
     * @return CP 写成功回执
     * @throws IllegalArgumentException 参数非法时
     * @throws RegistryException        未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck putPersistentInstance(PersistentInstanceRegistration instance, String idempotencyKey) {
        if (instance == null) {
            throw new IllegalArgumentException("instance must not be null");
        }
        PersistentInstanceWrite write = toWrite(instance);
        byte[] payload = CpWritePayloadCodec.encode(write);
        CpWriteRequest request = CpWriteRequest.newBuilder()
                .setOperation(CpOperation.PUT_PERSISTENT_INSTANCE.name())
                .setPayload(ByteString.copyFrom(payload))
                .setIdempotencyKey(normalizeIdempotencyKey(idempotencyKey))
                .setProtocolVersion(options.protocolVersion())
                .build();
        return execute("putPersistentInstance", request);
    }

    /**
     * 删除一个 CP 持久实例（删除不存在实例时服务端按幂等成功处理）。
     *
     * @param serviceKey     Weaver 服务键（三元组均非空）
     * @param host           主机地址，非空
     * @param port           端口，1..65535
     * @param idempotencyKey 幂等键，可为 null/空串
     * @return CP 写成功回执
     * @throws IllegalArgumentException 参数非法时
     * @throws RegistryException        未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck deletePersistentInstance(ServiceKey serviceKey, String host, int port,
                                               String idempotencyKey) {
        SdkKeys.validateServiceKey(serviceKey);
        String normalizedHost = normalizeHost(host);
        int normalizedPort = validatePort(port);
        CpInstanceKey key = CpInstanceKey.of(toCpServiceKey(serviceKey), normalizedHost, normalizedPort);
        byte[] payload = CpWritePayloadCodec.encode(PersistentInstanceDelete.of(key));
        CpWriteRequest request = CpWriteRequest.newBuilder()
                .setOperation(CpOperation.DELETE_PERSISTENT_INSTANCE.name())
                .setPayload(ByteString.copyFrom(payload))
                .setIdempotencyKey(normalizeIdempotencyKey(idempotencyKey))
                .setProtocolVersion(options.protocolVersion())
                .build();
        return execute("deletePersistentInstance", request);
    }

    /** SDK 注册请求 → CP 领域写载荷。 */
    private static PersistentInstanceWrite toWrite(PersistentInstanceRegistration instance) {
        CpServiceKey serviceKey = toCpServiceKey(instance.serviceKey());
        CpInstanceKey key = CpInstanceKey.of(serviceKey, instance.host(), instance.port());
        PersistentInstanceSpec spec = PersistentInstanceSpec.of(instance.instanceId(), instance.enabled(),
                instance.weight(), instance.metadata(), instance.protocol(), instance.zone(),
                instance.region(), instance.version(), instance.cluster());
        return PersistentInstanceWrite.of(key, spec);
    }

    /** proto ServiceKey → CP 服务键（三元组字段原样透传，group 必须非空）。 */
    private static CpServiceKey toCpServiceKey(ServiceKey serviceKey) {
        return CpServiceKey.of(serviceKey.getNamespace(), serviceKey.getGroup(), serviceKey.getServiceName());
    }

    /** 发送 CP 写请求并统一处理应答/错误。 */
    private CpWriteAck execute(String action, CpWriteRequest request) {
        final CpWriteResponse response;
        try {
            response = sessionManager.cpWrite(request);
        } catch (RuntimeException e) {
            throw SdkErrors.fromThrowable(e);
        }
        if (response == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "empty CP write response for " + action);
        }
        if (response.getCode() != com.meepio.middleware.weaver.proto.ErrorCode.OK) {
            throw SdkErrors.fromProto(response.getCode(), response.getMessage());
        }
        return new CpWriteAck(response.getCpRev(), response.getResourceVersion(),
                response.getPayload().toByteArray());
    }

    /** 校验并归一化主机地址。 */
    private static String normalizeHost(String host) {
        if (host == null) {
            throw new IllegalArgumentException("host must not be empty");
        }
        String trimmed = host.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        return trimmed;
    }

    /** 校验端口范围 1..65535。 */
    private static int validatePort(int port) {
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        return port;
    }

    /** 幂等键归一化：null 或空白转为空串（不启用幂等表）。 */
    private static String normalizeIdempotencyKey(String idempotencyKey) {
        if (idempotencyKey == null) {
            return "";
        }
        return idempotencyKey.trim();
    }
}
