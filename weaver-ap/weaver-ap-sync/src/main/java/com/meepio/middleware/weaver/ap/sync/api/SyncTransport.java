package com.meepio.middleware.weaver.ap.sync.api;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;

/**
 * 集群同步传输端口（port）：把同步状态机与具体 RPC 实现解耦。
 * <p>
 * 领域层只依赖本接口；gRPC 实现放在 {@code weaver-server-grpc} 的 transport/mapper 包，
 * 保证协议生成类型不渗入同步领域包（§20.1.2 规则 3）。
 * 实现返回的失败请通过返回 null / 抛 RuntimeException 表达，由协调器按重试策略处理。
 */
public interface SyncTransport {
    /**
     * 向指定对等节点拉取区间变更（PullChanges 流式响应的聚合结果）。
     * <p>
     * 传输失败时返回 {@code null}，协调器据此计一次失败并走重试/快照升级。
     *
     * @param peer    对等节点 ID
     * @param command 区间拉取命令
     * @return 聚合后的有序批次；失败返回 null
     */
    SyncBatch pullChanges(String peer, PullChangesCommand command);

    /**
     * 拉取内部快照（服务全量或单 source scope）。
     *
     * @param peer         对等节点 ID（提供方）
     * @param serviceKey   服务键
     * @param sourceNodeId 目标 source；null 表示整服务 bootstrap
     * @return 内部快照；失败返回 null
     */
    InternalApSnapshot fetchInternalSnapshot(String peer, ServiceKey serviceKey, String sourceNodeId);

    /**
     * 请求对端服务的内部状态摘要。
     *
     * @param peer       对等节点 ID
     * @param serviceKey 服务键
     * @return 摘要结果；失败返回 null
     */
    ServiceDigestResult serviceDigest(String peer, ServiceKey serviceKey);

    /**
     * 向对端通告本节点启动 epoch。
     *
     * @param peer         对等节点 ID
     * @param announcement 通告内容
     * @return 对端确认；失败返回 null
     */
    EpochAnnounceAck announceEpoch(String peer, EpochAnnouncement announcement);

    /**
     * 向对端主动推送一批本地源变更（ClusterSync 双向流入口）。
     * <p>
     * 实现必须非阻塞：对端发送队列满时直接返回 {@code false}，由发送端标记待补拉并
     * 依靠摘要/快照补齐，绝不阻塞本地业务写入或心跳路径。
     * 默认实现返回 {@code false}，便于只读拉取型测试替身保持兼容。
     *
     * @param peer  对端节点 ID
     * @param batch 待推送批次
     * @return true 表示已成功入队/发送；false 表示失败或对端队列已满
     */
    default boolean pushBatch(String peer, SyncBatch batch) {
        return false;
    }
}
