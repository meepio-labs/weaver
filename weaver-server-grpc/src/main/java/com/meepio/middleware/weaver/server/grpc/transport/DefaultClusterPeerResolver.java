package com.meepio.middleware.weaver.server.grpc.transport;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * 默认 {@link ClusterPeerResolver}：维护 {@code nodeId -> host:port} 映射，
 * 并按目标地址懒创建、缓存 {@link ManagedChannel}。
 * <p>
 * 通道复用策略：多个 nodeId 指向同一 {@code host:port} 时共享同一个通道；
 * 通道在首次请求时创建，避免启动阶段对未就绪节点建立无谓连接；
 * 全部通道在 {@link #close()} 时统一优雅关闭。
 * <p>
 * 线程安全：内部使用 {@link ConcurrentHashMap}，允许并发解析、注册与关闭。
 */
public final class DefaultClusterPeerResolver implements ClusterPeerResolver {
    /** 关闭通道时等待优雅终止的最长毫秒数，避免停机被不可达对端无限拖住。 */
    private static final long CLOSE_AWAIT_MS = 1_000L;

    /**
     * 通道创建工厂：把目标串（{@code host:port}）转换为 gRPC 通道。
     * <p>
     * 抽象出工厂是为了进程内测试可注入 {@code InProcessChannel}，生产使用网络通道。
     */
    public interface ChannelFactory {
        /**
         * 为指定目标串创建通道。
         *
         * @param target gRPC 目标串
         * @return 新建通道，不能为 null
         */
        ManagedChannel create(String target);
    }

    /** 通道创建工厂。 */
    private final ChannelFactory channelFactory;
    /** nodeId → 端点；显式种子与 Gossip 发现共用。 */
    private final ConcurrentHashMap<String, PeerEndpoint> endpoints =
            new ConcurrentHashMap<String, PeerEndpoint>();
    /** 目标串 → 通道缓存，按地址复用。 */
    private final ConcurrentHashMap<String, ManagedChannel> channels =
            new ConcurrentHashMap<String, ManagedChannel>();

    /**
     * 构造解析器。
     *
     * @param channelFactory 通道工厂，不能为空
     */
    public DefaultClusterPeerResolver(ChannelFactory channelFactory) {
        if (channelFactory == null) {
            throw new IllegalArgumentException("channelFactory must not be null");
        }
        this.channelFactory = channelFactory;
    }

    /**
     * 创建生产默认解析器：使用 {@link ManagedChannelBuilder#forTarget(String)} 与明文传输。
     * <p>
     * 实际传输提供方（Netty）由运行时 classpath 决定；本模块只依赖 gRPC API。
     *
     * @return 生产解析器
     */
    public static DefaultClusterPeerResolver forNetwork() {
        return new DefaultClusterPeerResolver(new ChannelFactory() {
            @Override
            public ManagedChannel create(String target) {
                return ManagedChannelBuilder.forTarget(target).usePlaintext().build();
            }
        });
    }

    @Override
    public PeerEndpoint endpoint(String nodeId) {
        if (nodeId == null) {
            return null;
        }
        return endpoints.get(nodeId);
    }

    @Override
    public void register(String nodeId, String host, int port) {
        // 非法节点标识或非法地址直接忽略，避免污染解析表；覆盖写允许节点地址变更。
        if (nodeId == null || nodeId.isEmpty() || host == null || host.trim().isEmpty()
                || port <= 0 || port > 65535) {
            return;
        }
        // 覆盖写：地址变更后下一次 channel(nodeId) 即解析到新端点；旧通道可能被其他 nodeId 共享，
        // 因此不在此关闭，统一在 close() 中释放。
        endpoints.put(nodeId, new PeerEndpoint(host, port));
    }

    @Override
    public boolean registerIfAbsent(String nodeId, String host, int port) {
        if (nodeId == null || nodeId.isEmpty()) {
            return false;
        }
        // 简单校验地址合法性，避免把 Gossip 中的空地址写入导致通道创建失败。
        if (host == null || host.trim().isEmpty() || port <= 0 || port > 65535) {
            return false;
        }
        return endpoints.putIfAbsent(nodeId, new PeerEndpoint(host, port)) == null;
    }

    @Override
    public Set<String> nodeIds() {
        return Collections.unmodifiableSet(new HashSet<String>(endpoints.keySet()));
    }

    @Override
    public ManagedChannel channel(String nodeId) {
        PeerEndpoint endpoint = endpoint(nodeId);
        if (endpoint == null) {
            return null;
        }
        return channelFor(endpoint.host(), endpoint.port());
    }

    @Override
    public ManagedChannel channelFor(String host, int port) {
        PeerEndpoint endpoint;
        try {
            endpoint = new PeerEndpoint(host, port);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
        String target = endpoint.target();
        ManagedChannel existing = channels.get(target);
        if (existing != null) {
            return existing;
        }
        ManagedChannel created;
        try {
            created = channelFactory.create(target);
        } catch (RuntimeException failure) {
            // 传输提供方缺失或参数错误视为不可用，返回 null 由调用方按 RPC 失败处理。
            return null;
        }
        if (created == null) {
            return null;
        }
        ManagedChannel raced = channels.putIfAbsent(target, created);
        if (raced != null) {
            // 并发创建竞争失败者：关闭自己多创建的通道，避免泄漏。
            created.shutdownNow();
            return raced;
        }
        return created;
    }

    @Override
    public void close() {
        // 先关闭全部通道；不可达对端的连接等待时间由 CLOSE_AWAIT_MS 限定。
        for (ManagedChannel channel : channels.values()) {
            try {
                channel.shutdown();
            } catch (RuntimeException ignored) {
                // 单个通道关闭失败不阻断其余通道释放。
            }
        }
        for (ManagedChannel channel : channels.values()) {
            try {
                if (!channel.awaitTermination(CLOSE_AWAIT_MS, TimeUnit.MILLISECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException interrupted) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            } catch (RuntimeException ignored) {
                // 忽略关闭期间的异常，确保 close() 幂等可重复调用。
            }
        }
        channels.clear();
        endpoints.clear();
    }
}
