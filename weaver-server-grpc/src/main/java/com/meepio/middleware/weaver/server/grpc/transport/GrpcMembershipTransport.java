package com.meepio.middleware.weaver.server.grpc.transport;

import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.MembershipTransport;
import com.meepio.middleware.weaver.ap.membership.swim.PingResult;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.proto.ClusterServiceGrpc;
import com.meepio.middleware.weaver.proto.GossipRequest;
import com.meepio.middleware.weaver.proto.GossipResponse;
import com.meepio.middleware.weaver.proto.PingRequest;
import com.meepio.middleware.weaver.proto.PingResponse;
import com.meepio.middleware.weaver.server.grpc.mapping.ClusterProtoMapper;
import io.grpc.ManagedChannel;

import java.util.concurrent.TimeUnit;

/**
 * 基于 gRPC {@code ClusterService.Ping/Gossip} 的 SWIM 成员传输实现，
 * 同时实现 {@link PingForwarder} 供服务端处理代理探测请求。
 * <p>
 * 超时策略：
 * <ul>
 *   <li>直接 Ping / Gossip 使用 {@code swimProbeTimeoutMs}；</li>
 *   <li>代理 Ping（{@code pingVia}）的超时放大为直接超时的 2 倍，因为代理节点内部
 *       还需要向目标发起一次直接 Ping，需给嵌套调用留出时间预算。</li>
 * </ul>
 * <p>
 * 所有 RPC 异常都被转换为失败结果（{@link PingResult#failure} / {@code null}），
 * 不向 SWIM 状态机或 gRPC 回调线程抛出，保证故障探测与 gossip 路径可收敛。
 */
public final class GrpcMembershipTransport implements MembershipTransport, PingForwarder {
    /** 最小 RPC 超时下界（毫秒），避免配置为 0 导致立即超时。 */
    private static final long MIN_TIMEOUT_MS = 50L;

    /** 对等节点解析器。 */
    private final ClusterPeerResolver resolver;
    /** 全局配置：协议版本与 SWIM 探测超时。 */
    private final RegistryConfig config;
    /** 注入时钟：用于 Ping 发送时间与 Gossip 响应接收时间。 */
    private final Clock clock;

    /**
     * 构造成员传输实现。
     *
     * @param resolver 对等节点解析器，不能为空
     * @param config   全局配置，不能为空
     * @param clock    注入时钟，不能为空
     */
    public GrpcMembershipTransport(ClusterPeerResolver resolver, RegistryConfig config, Clock clock) {
        if (resolver == null) {
            throw new IllegalArgumentException("resolver must not be null");
        }
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.resolver = resolver;
        this.config = config;
        this.clock = clock;
    }

    /**
     * 直接探测：向目标 host/port 发送 {@code proxy=false} 的 Ping。
     * <p>
     * 成功响应时顺带把 {@code targetNodeId -> host/port} 写入解析器（仅当未知），
     * 便于后续 Gossip/同步直接按 nodeId 建立通道。
     */
    @Override
    public PingResult ping(String targetNodeId, String host, int port, boolean proxy, String requesterNodeId) {
        ManagedChannel channel = resolver.channelFor(host, port);
        if (channel == null) {
            return PingResult.failure("no channel for " + host + ":" + port);
        }
        PingRequest request = PingRequest.newBuilder()
                .setTargetNodeId(nullToEmpty(targetNodeId))
                .setTargetHost(nullToEmpty(host))
                .setTargetPort(port)
                .setSendTimeMs(clock.currentTimeMillis())
                .setProxy(proxy)
                .setRequesterNodeId(nullToEmpty(requesterNodeId))
                .setProtocolVersion(config.protocolVersion())
                .build();
        try {
            PingResponse response = ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(directTimeoutMs(), TimeUnit.MILLISECONDS)
                    .ping(request);
            PingResult result = toPingResult(response);
            if (result.success() && targetNodeId != null && !targetNodeId.isEmpty() && host != null
                    && !host.trim().isEmpty()) {
                // 仅补全未知端点：不覆盖显式种子或已确认的地址，避免被 0.0.0.0 等通告地址污染。
                resolver.registerIfAbsent(targetNodeId, host, port);
            }
            return result;
        } catch (RuntimeException failure) {
            return PingResult.failure(failure.getClass().getSimpleName() + ": " + failure.getMessage());
        }
    }

    /**
     * 间接探测：把 {@code proxy=true} 的 Ping 发送给代理节点，由代理节点直连目标并回传结果。
     */
    @Override
    public PingResult pingVia(String proxyNodeId, String targetNodeId, String host, int port,
                              String requesterNodeId) {
        ManagedChannel channel = resolver.channel(proxyNodeId);
        if (channel == null) {
            return PingResult.failure("unknown proxy node: " + proxyNodeId);
        }
        PingRequest request = PingRequest.newBuilder()
                .setTargetNodeId(nullToEmpty(targetNodeId))
                .setTargetHost(nullToEmpty(host))
                .setTargetPort(port)
                .setSendTimeMs(clock.currentTimeMillis())
                .setProxy(true)
                .setRequesterNodeId(nullToEmpty(requesterNodeId))
                .setProtocolVersion(config.protocolVersion())
                .build();
        try {
            PingResponse response = ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(proxyTimeoutMs(), TimeUnit.MILLISECONDS)
                    .ping(request);
            return toPingResult(response);
        } catch (RuntimeException failure) {
            return PingResult.failure(failure.getClass().getSimpleName() + ": " + failure.getMessage());
        }
    }

    /**
     * 向对端发送一次 Gossip 交换并接收其响应成员向量。
     *
     * @return 对端 Gossip 消息；任一异常返回 null
     */
    @Override
    public GossipMessage gossip(String peerNodeId, GossipMessage request) {
        if (peerNodeId == null || request == null) {
            return null;
        }
        ManagedChannel channel = resolver.channel(peerNodeId);
        if (channel == null) {
            return null;
        }
        GossipRequest protoRequest = ClusterProtoMapper.toProto(request, config.protocolVersion());
        try {
            GossipResponse response = ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(directTimeoutMs(), TimeUnit.MILLISECONDS)
                    .gossip(protoRequest);
            // 响应帧不携带发送时间，以本节点接收时刻作为 DEAD 谣言窗口判定基准。
            return ClusterProtoMapper.gossipFromProto(response, clock.currentTimeMillis());
        } catch (RuntimeException failure) {
            return null;
        }
    }

    /**
     * 代理转发入口（服务端 Ping handler 调用）：直接向目标地址发送 {@code proxy=false} 的 Ping。
     * <p>
     * 强制清除 {@code proxy} 标志避免代理链递归；失败时返回携带 {@code UNAVAILABLE} 的响应。
     */
    @Override
    public PingResponse forward(PingRequest request) {
        if (request == null || request.getTargetHost().isEmpty() || request.getTargetPort() <= 0) {
            return errorResponse("invalid ping forward target");
        }
        ManagedChannel channel = resolver.channelFor(request.getTargetHost(), request.getTargetPort());
        if (channel == null) {
            return errorResponse("no channel for " + request.getTargetHost() + ":" + request.getTargetPort());
        }
        try {
            return ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(directTimeoutMs(), TimeUnit.MILLISECONDS)
                    .ping(request.toBuilder().setProxy(false).build());
        } catch (RuntimeException failure) {
            return errorResponse(failure.getClass().getSimpleName() + ": " + failure.getMessage());
        }
    }

    /** 直接探测 / Gossip 的超时（毫秒）。 */
    private long directTimeoutMs() {
        return Math.max(MIN_TIMEOUT_MS, config.swimProbeTimeoutMs());
    }

    /** 代理探测的超时（毫秒）：留出代理节点内部二次直接探测的预算。 */
    private long proxyTimeoutMs() {
        return directTimeoutMs() * 2L;
    }

    /** proto PingResponse → 领域 PingResult；非 OK/UNSPECIFIED 错误码均视为失败。 */
    private static PingResult toPingResult(PingResponse response) {
        if (response == null) {
            return PingResult.failure("empty ping response");
        }
        com.meepio.middleware.weaver.proto.ErrorCode code = response.getCode();
        if (code != com.meepio.middleware.weaver.proto.ErrorCode.OK
                && code != com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED) {
            return PingResult.failure(response.getMessage());
        }
        return PingResult.success(response.getNodeId(), response.getUpEpoch(), response.getIncarnation(),
                response.getReceivedTimeMs());
    }

    /** 构造失败 PingResponse（服务端转发路径使用）。 */
    private static PingResponse errorResponse(String message) {
        return PingResponse.newBuilder()
                .setCode(com.meepio.middleware.weaver.proto.ErrorCode.UNAVAILABLE)
                .setMessage(message == null ? "" : message)
                .build();
    }

    /** null 归一化为空串，避免 proto setter NPE。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
