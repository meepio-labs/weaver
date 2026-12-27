package com.meepio.middleware.weaver.sdk.transport;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

/**
 * 基于 gRPC Netty 的默认 {@link ChannelFactory} 实现。
 *
 * <p>M1 阶段固定使用明文传输（{@code usePlaintext()}），与当前服务端 {@code DiscoveryNodeServer}
 * 的 Netty 明文监听保持一致；生产如需 TLS，应在后续版本通过 {@code SdkOptions} 扩展证书配置后
 * 在本类中启用，而不是让业务自行拼装通道。</p>
 *
 * <p>通道创建只构造目标描述，不立即建立 TCP 连接；真正的连接在首次 RPC（Hello）时建立。</p>
 */
public final class NettyChannelFactory implements ChannelFactory {
    /**
     * 为指定 endpoint 创建 Netty 通道。
     *
     * @param endpoint 接入节点地址（{@code host:port} 或 gRPC target），不能为空
     * @return 新建的 Netty ManagedChannel
     */
    @Override
    public ManagedChannel create(String endpoint) {
        if (endpoint == null || endpoint.trim().isEmpty()) {
            throw new IllegalArgumentException("endpoint must not be blank");
        }
        // usePlaintext 仅用于 M1 明文链路；TLS 作为后续安全能力在工厂内部统一扩展。
        return NettyChannelBuilder.forTarget(endpoint)
                .usePlaintext()
                .build();
    }
}
