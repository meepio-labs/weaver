package com.meepio.middleware.weaver.ap.membership.swim;

/**
 * SWIM 成员传输端口：把成员探测与 gossip 交换与具体 RPC 解耦。
 * <p>
 * 实现放在 weaver-server-grpc 的 transport 包，成员领域模块不依赖 proto 生成类型。
 */
public interface MembershipTransport {
    /**
     * 直接或通过代理节点探测目标成员（Ping）。
     *
     * @param targetNodeId   目标节点 ID
     * @param host           目标地址
     * @param port           目标端口
     * @param proxy          true 表示由 requester 代发间接探测
     * @param requesterNodeId 间接探测发起方节点 ID
     * @return 探测结果；超时或失败返回 success=false
     */
    PingResult ping(String targetNodeId, String host, int port, boolean proxy, String requesterNodeId);

    /**
     * 通过指定代理节点对目标成员执行一次间接探测（SWIM indirect ping）。
     * <p>
     * 默认实现退化为 {@link #ping(String, String, int, boolean, String)} 的 {@code proxy=true}
     * 形式，便于仅实现直接探测的测试替身保持兼容；生产 gRPC 实现应把 {@code proxyNodeId}
     * 作为被请求代发的对等节点，由该节点向目标发 ping 并回传结果。
     *
     * @param proxyNodeId     被请求代发探测的代理节点 ID
     * @param targetNodeId    目标节点 ID
     * @param host            目标地址
     * @param port            目标端口
     * @param requesterNodeId 间接探测发起方节点 ID
     * @return 探测结果；超时或失败返回 success=false
     */
    default PingResult pingVia(String proxyNodeId, String targetNodeId, String host, int port,
                               String requesterNodeId) {
        return ping(targetNodeId, host, port, true, requesterNodeId);
    }

    /**
     * 向对端发送一次 Gossip 交换并接收其对等响应（反熵）。
     *
     * @param peerNodeId 对端节点 ID
     * @param request    本地成员状态向量
     * @return 对端成员状态向量；失败返回 null
     */
    GossipMessage gossip(String peerNodeId, GossipMessage request);
}

