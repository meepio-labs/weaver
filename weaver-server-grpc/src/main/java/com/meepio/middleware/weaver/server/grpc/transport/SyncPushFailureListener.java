package com.meepio.middleware.weaver.server.grpc.transport;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

/**
 * 集群同步推送失败回调：推送队列满、RPC 失败或对端 ack 超时统一上报给发送端。
 * <p>
 * 回调在推送后台线程执行，必须是非阻塞的纯内存操作（例如标记待补拉），
 * 绝不能再次发起 RPC 或阻塞等待；同步协调器会在后续调度周期通过摘要/快照补齐。
 */
public interface SyncPushFailureListener {
    /**
     * 通知某个 {@code (peer, service)} 的推送批次失败。
     *
     * @param peerNodeId 对端节点 ID
     * @param serviceKey 服务键
     * @param reason     失败原因（诊断用）
     */
    void onPushFailed(String peerNodeId, ServiceKey serviceKey, String reason);
}
