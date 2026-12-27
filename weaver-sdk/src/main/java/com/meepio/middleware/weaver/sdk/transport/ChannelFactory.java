package com.meepio.middleware.weaver.sdk.transport;

import io.grpc.ManagedChannel;

/**
 * SDK gRPC 传输通道工厂：把“接入节点地址”转换为可用的 {@link ManagedChannel}。
 *
 * <p>抽离该接口的目的：</p>
 * <ul>
 *   <li>生产实现 {@link NettyChannelFactory} 基于 Netty 构建真实 HTTP/2 连接；</li>
 *   <li>测试可注入 {@code InProcessChannelBuilder} 通道，在不占用端口的情况下验证完整 SDK 链路；</li>
 *   <li>后续如需 TLS、自定义负载均衡策略或代理，只需新增实现，不改动会话与订阅逻辑。</li>
 * </ul>
 *
 * <p>约定：每次调用必须返回一个全新的通道，由 {@code SessionManager} 独占并在连接失效时负责关闭；
 * 工厂自身不缓存、不共享通道，避免重连时旧连接状态污染新连接。</p>
 */
public interface ChannelFactory {
    /**
     * 为指定接入节点创建新的 gRPC 通道。
     *
     * @param endpoint 接入节点地址（{@code host:port} 或 gRPC target），不能为空
     * @return 新建且尚未关闭的通道
     */
    ManagedChannel create(String endpoint);
}
