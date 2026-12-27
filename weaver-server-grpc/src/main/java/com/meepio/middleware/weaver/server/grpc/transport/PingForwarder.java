package com.meepio.middleware.weaver.server.grpc.transport;

import com.meepio.middleware.weaver.proto.PingRequest;
import com.meepio.middleware.weaver.proto.PingResponse;

/**
 * SWIM 间接探测转发端口：把 {@code proxy=true} 的 Ping 请求直接转发到目标节点。
 * <p>
 * 实现必须强制把转发请求的 {@code proxy} 置为 {@code false}，避免代理链递归；
 * 任何网络异常都应转换为携带错误码的 {@link PingResponse}，不向服务端回调线程抛出异常。
 */
public interface PingForwarder {
    /**
     * 向请求中声明的目标节点转发一次直接 Ping。
     *
     * @param request 原始 Ping 请求（允许 {@code proxy=true}）
     * @return Ping 响应（失败时携带错误码与说明）
     */
    PingResponse forward(PingRequest request);
}
