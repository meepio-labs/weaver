package com.meepio.middleware.weaver.server.grpc.transport;

import io.grpc.ManagedChannel;

import java.util.Set;

/**
 * 集群对等节点端点解析与 gRPC 通道缓存端口。
 * <p>
 * 设计意图：同步/成员传输层只按 {@code nodeId} 或 {@code host+port} 取 {@link ManagedChannel}，
 * 不关心通道由谁创建、如何复用与何时关闭；进程内测试可注入 {@code InProcessChannelFactory}，
 * 生产环境使用 Netty 通道。实现必须是线程安全的。
 * <p>
 * 约定：未注册或无法解析的节点返回 {@code null}，由调用方按 RPC 失败处理，禁止抛出未检查异常
 * 拖垮调度线程。
 */
public interface ClusterPeerResolver extends AutoCloseable {
    /**
     * 查询已注册节点对应的端点。
     *
     * @param nodeId 节点 ID
     * @return 端点；未知节点返回 null
     */
    PeerEndpoint endpoint(String nodeId);

    /**
     * 注册或刷新节点端点（种子配置、Gossip 发现均可调用）。
     *
     * @param nodeId 节点 ID
     * @param host   主机名或 IP
     * @param port   端口
     */
    void register(String nodeId, String host, int port);

    /**
     * 仅当节点尚未注册时写入端点（避免 Gossip 发现覆盖显式种子配置）。
     *
     * @param nodeId 节点 ID
     * @param host   主机名或 IP
     * @param port   端口
     * @return true 表示本次实际写入了新端点
     */
    boolean registerIfAbsent(String nodeId, String host, int port);

    /**
     * 返回当前已知的全部节点 ID。
     *
     * @return 节点 ID 集合（防御性拷贝）
     */
    Set<String> nodeIds();

    /**
     * 按节点 ID 获取（必要时懒创建）gRPC 通道。
     *
     * @param nodeId 节点 ID
     * @return 通道；未知节点或创建失败返回 null
     */
    ManagedChannel channel(String nodeId);

    /**
     * 按地址获取（必要时懒创建）gRPC 通道，用于 SWIM 直接探测等只知道 host/port 的场景。
     *
     * @param host 主机名或 IP
     * @param port 端口
     * @return 通道；无法创建返回 null
     */
    ManagedChannel channelFor(String host, int port);

    /** 关闭并释放本解析器创建的全部通道。 */
    @Override
    void close();
}
