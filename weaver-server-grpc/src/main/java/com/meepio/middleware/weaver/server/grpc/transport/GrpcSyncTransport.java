package com.meepio.middleware.weaver.server.grpc.transport;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.ServiceDigestResult;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.proto.AnnounceEpochRequest;
import com.meepio.middleware.weaver.proto.ChangeBatch;
import com.meepio.middleware.weaver.proto.ClusterServiceGrpc;
import com.meepio.middleware.weaver.proto.FetchInternalSnapshotRequest;
import com.meepio.middleware.weaver.proto.InternalSnapshotChunk;
import com.meepio.middleware.weaver.proto.PullChangesRequest;
import com.meepio.middleware.weaver.proto.ServiceDigestRequest;
import com.meepio.middleware.weaver.proto.SyncAck;
import com.meepio.middleware.weaver.proto.SyncFrame;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import com.meepio.middleware.weaver.server.grpc.error.GrpcErrorMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ClusterProtoMapper;
import com.meepio.middleware.weaver.server.grpc.mapping.ProtoConverter;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 基于 gRPC 的集群同步传输实现（{@link SyncTransport} 的 gRPC 适配层）。
 * <p>
 * 负责四类集群同步 RPC 的编解码与超时控制：
 * <ul>
 *   <li>拉取型（同步阻塞，由同步调度线程调用）：{@code PullChanges}、{@code FetchInternalSnapshot}、
 *       {@code ServiceDigest}、{@code AnnounceEpoch}；</li>
 *   <li>推送型（严格非阻塞）：{@link #pushBatch(String, SyncBatch)} 仅把批次放入 per-peer 有界队列，
 *       由后台推送线程通过 {@code ClusterSync} 双向流发送；队列满或 RPC 失败时返回 false 并
 *       通过 {@link SyncPushFailureListener} 通知发送端标记待补拉，绝不阻塞本地 AP 写路径。</li>
 * </ul>
 * <p>
 * 失败语义：拉取型 RPC 失败统一返回 {@code null}，不抛出未检查异常，由协调器按重试/快照升级处理。
 * 内部快照传输会校验分片完整性（索引连续、数量一致、每片 checksum 一致、整包 SHA-256 匹配）
 * 后才反序列化，任何校验失败都返回 null 并触发上层重新拉取。
 */
public final class GrpcSyncTransport implements SyncTransport, AutoCloseable {
    /** 拉取型/元数据型 RPC 的统一超时（毫秒）；覆盖单次 Interval/Snapshot 传输。 */
    private static final long RPC_TIMEOUT_MS = 5_000L;
    /** 推送批次等待对端 ack 的超时（毫秒），超时视为失败并标记待补拉。 */
    private static final long PUSH_ACK_TIMEOUT_MS = 5_000L;
    /** 推送后台线程数：固定小池隔离慢 peer，避免阻塞调度线程与 AP 写线程。 */
    private static final int PUSH_SENDER_THREADS = 2;

    /** 对等节点解析器：按 nodeId 取通道。 */
    private final ClusterPeerResolver resolver;
    /** 全局配置：协议版本与单 peer 队列容量。 */
    private final RegistryConfig config;
    /** 注入时钟（保留用于未来退避扩展与统一时间源约束）。 */
    private final Clock clock;
    /** 推送失败回调；允许构造后再注入（解决与 ClusterSyncSender 的装配顺序环）。 */
    private volatile SyncPushFailureListener failureListener;
    /** 推送发送线程池：守护线程，进程退出不阻塞。 */
    private final ExecutorService pushExecutor;
    /** peer → 有界推送队列。 */
    private final ConcurrentHashMap<String, PeerQueue> peerQueues =
            new ConcurrentHashMap<String, PeerQueue>();

    /**
     * 构造传输实现（不带失败回调）。
     *
     * @param resolver 对等节点解析器，不能为空
     * @param config   全局配置，不能为空
     * @param clock    注入时钟，不能为空
     */
    public GrpcSyncTransport(ClusterPeerResolver resolver, RegistryConfig config, Clock clock) {
        this(resolver, config, clock, null);
    }

    /**
     * 构造传输实现。
     *
     * @param resolver        对等节点解析器，不能为空
     * @param config          全局配置，不能为空
     * @param clock           注入时钟，不能为空
     * @param failureListener 推送失败回调，允许为 null
     */
    public GrpcSyncTransport(ClusterPeerResolver resolver, RegistryConfig config, Clock clock,
                             SyncPushFailureListener failureListener) {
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
        this.failureListener = failureListener;
        this.pushExecutor = Executors.newFixedThreadPool(PUSH_SENDER_THREADS,
                new NamedThreadFactory("weaver-cluster-push", true));
    }

    /**
     * 运行期注册推送失败回调（构造顺序上发送器晚于传输创建时使用）。
     *
     * @param listener 失败回调，允许为 null 表示清除
     */
    public void setFailureListener(SyncPushFailureListener listener) {
        this.failureListener = listener;
    }

    /**
     * 拉取区间变更：流式 {@code PullChanges} 聚合成单个 {@link SyncBatch}。
     * <p>
     * 聚合规则：事件按源端顺序拼接；任一帧声明 truncated 则整体 truncated；
     * 出现多个不同 epoch 的帧视为异常（truncated=true），促使协调器升级快照。
     * 空流或异常返回 null。
     */
    @Override
    public SyncBatch pullChanges(String peer, PullChangesCommand command) {
        if (peer == null || command == null) {
            return null;
        }
        ManagedChannel channel = resolver.channel(peer);
        if (channel == null) {
            return null;
        }
        PullChangesRequest request = PullChangesRequest.newBuilder()
                .setSourceNodeId(command.sourceNodeId())
                .setServiceKey(ProtoConverter.toProto(command.serviceKey()))
                .setEpoch(command.epoch())
                .setFromSeqExclusive(command.fromSeqExclusive())
                .setToSeqInclusive(command.toSeqInclusive())
                .setMaxCount(command.maxCount())
                .setProtocolVersion(config.protocolVersion())
                .build();
        try {
            Iterator<ChangeBatch> iterator = ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .pullChanges(request);
            List<ChangeEvent> events = new ArrayList<ChangeEvent>();
            boolean truncated = false;
            boolean any = false;
            long epoch = command.epoch();
            long oldestSeq = 0L;
            long latestSeq = 0L;
            long prunedThroughSeq = 0L;
            while (iterator.hasNext()) {
                SyncBatch mapped = ClusterProtoMapper.syncBatchFromProto(iterator.next());
                if (!any) {
                    epoch = mapped.epoch();
                    any = true;
                } else if (epoch != mapped.epoch()) {
                    // 同一流出现跨 epoch 帧：不尝试拼接，直接标记 truncated 让协调器拉快照。
                    truncated = true;
                    epoch = Math.max(epoch, mapped.epoch());
                }
                events.addAll(mapped.events());
                truncated = truncated || mapped.truncated();
                if (mapped.oldestSeq() > 0L && (oldestSeq == 0L || mapped.oldestSeq() < oldestSeq)) {
                    oldestSeq = mapped.oldestSeq();
                }
                latestSeq = Math.max(latestSeq, mapped.latestSeq());
                prunedThroughSeq = Math.max(prunedThroughSeq, mapped.prunedThroughSeq());
            }
            if (!any) {
                return null;
            }
            return new SyncBatch(command.sourceNodeId(), epoch, command.serviceKey(), events,
                    truncated, oldestSeq, latestSeq, prunedThroughSeq);
        } catch (RuntimeException failure) {
            // 传输失败：返回 null，由 ApSyncCoordinator 计重试次数并在阈值后升级快照。
            return null;
        }
    }

    /**
     * 拉取内部 AP 快照：流式收集分片，校验并重组后反序列化。
     * <p>
     * 安全校验顺序：
     * <ol>
     *   <li>分片数量必须等于首片声明的 chunk_count；</li>
     *   <li>每片 chunk_index 必须在 [0, chunk_count) 且不重复；</li>
     *   <li>每片 checksum 必须与首片一致；</li>
     *   <li>按 chunk_index 升序拼接全部 payload 后计算 SHA-256，必须与 checksum 相等；</li>
     *   <li>反序列化 proto {@code InternalApSnapshot} 并映射为领域对象。</li>
     * </ol>
     * 任何一步失败（含 RPC 异常）均返回 null。
     */
    @Override
    public InternalApSnapshot fetchInternalSnapshot(String peer, ServiceKey serviceKey, String sourceNodeId) {
        if (peer == null || serviceKey == null) {
            return null;
        }
        ManagedChannel channel = resolver.channel(peer);
        if (channel == null) {
            return null;
        }
        FetchInternalSnapshotRequest request = FetchInternalSnapshotRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(serviceKey))
                .setSourceNodeId(sourceNodeId == null ? "" : sourceNodeId)
                .setProtocolVersion(config.protocolVersion())
                .build();
        try {
            Iterator<InternalSnapshotChunk> iterator = ClusterServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .fetchInternalSnapshot(request);
            List<InternalSnapshotChunk> chunks = new ArrayList<InternalSnapshotChunk>();
            while (iterator.hasNext()) {
                chunks.add(iterator.next());
            }
            if (chunks.isEmpty()) {
                return null;
            }
            InternalSnapshotChunk first = chunks.get(0);
            int expectedCount = first.getChunkCount();
            String expectedChecksum = first.getChecksum();
            if (expectedCount <= 0 || chunks.size() != expectedCount
                    || expectedChecksum == null || expectedChecksum.isEmpty()) {
                return null;
            }
            // 按索引落位，同时校验每片的数量声明、checksum 与索引合法性。
            byte[][] parts = new byte[expectedCount][];
            int totalBytes = 0;
            for (InternalSnapshotChunk chunk : chunks) {
                int index = chunk.getChunkIndex();
                if (index < 0 || index >= expectedCount || parts[index] != null) {
                    return null;
                }
                if (chunk.getChunkCount() != expectedCount || !expectedChecksum.equals(chunk.getChecksum())) {
                    return null;
                }
                byte[] payload = chunk.getPayload().toByteArray();
                parts[index] = payload;
                totalBytes += payload.length;
            }
            // 按 chunk_index 顺序重组完整 payload。
            byte[] fullPayload = new byte[totalBytes];
            int offset = 0;
            for (byte[] part : parts) {
                if (part == null) {
                    // 校验和数量通过但存在空洞，说明分片不完整。
                    return null;
                }
                System.arraycopy(part, 0, fullPayload, offset, part.length);
                offset += part.length;
            }
            // 整包摘要校验：防止分片丢失/重复/内容损坏。
            if (!expectedChecksum.equals(StableSerializer.sha256Hex(fullPayload))) {
                return null;
            }
            com.meepio.middleware.weaver.proto.InternalApSnapshot protoSnapshot =
                    com.meepio.middleware.weaver.proto.InternalApSnapshot.parseFrom(fullPayload);
            return ClusterProtoMapper.internalSnapshotFromProto(protoSnapshot);
        } catch (IOException corrupt) {
            return null;
        } catch (RuntimeException failure) {
            return null;
        }
    }

    /** 请求对端服务摘要；失败返回 null。 */
    @Override
    public ServiceDigestResult serviceDigest(String peer, ServiceKey serviceKey) {
        if (peer == null || serviceKey == null) {
            return null;
        }
        ManagedChannel channel = resolver.channel(peer);
        if (channel == null) {
            return null;
        }
        ServiceDigestRequest request = ServiceDigestRequest.newBuilder()
                .setServiceKey(ProtoConverter.toProto(serviceKey))
                .setProtocolVersion(config.protocolVersion())
                .build();
        try {
            com.meepio.middleware.weaver.proto.ServiceDigestResponse response =
                    ClusterServiceGrpc.newBlockingStub(channel)
                            .withDeadlineAfter(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                            .serviceDigest(request);
            return ClusterProtoMapper.serviceDigestResultFromProto(response);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    /** 向对端通告本节点启动 epoch；失败返回 null，回退由对端返回 EPOCH_ROLLBACK 表达。 */
    @Override
    public EpochAnnounceAck announceEpoch(String peer, EpochAnnouncement announcement) {
        if (peer == null || announcement == null) {
            return null;
        }
        ManagedChannel channel = resolver.channel(peer);
        if (channel == null) {
            return null;
        }
        AnnounceEpochRequest request = AnnounceEpochRequest.newBuilder()
                .setProtocolVersion(config.protocolVersion())
                .setAnnounce(ClusterProtoMapper.toProto(announcement))
                .build();
        try {
            com.meepio.middleware.weaver.proto.AnnounceEpochResponse response =
                    ClusterServiceGrpc.newBlockingStub(channel)
                            .withDeadlineAfter(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                            .announceEpoch(request);
            return ClusterProtoMapper.epochAnnounceAckFromProto(response);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    /**
     * 非阻塞推送：把批次放入 per-peer 有界队列并触发后台发送。
     * <p>
     * 返回 false 的三种情况：对端未知/无通道、队列已满、执行器已关闭。
     * 调用方（{@code ClusterSyncSender}）收到 false 后会立即标记待补拉并由摘要/快照兜底。
     */
    @Override
    public boolean pushBatch(String peer, SyncBatch batch) {
        if (peer == null || peer.isEmpty() || batch == null) {
            return false;
        }
        if (resolver.channel(peer) == null) {
            return false;
        }
        PeerQueue queue = peerQueues.get(peer);
        if (queue == null) {
            PeerQueue created = new PeerQueue(Math.max(1, config.clusterSyncPeerQueueCapacity()));
            PeerQueue raced = peerQueues.putIfAbsent(peer, created);
            queue = raced == null ? created : raced;
        }
        if (!queue.offer(batch)) {
            // 队列满：快速失败，绝不阻塞发送线程/AP 写线程；失败通知放在 drain 或调用方处理。
            notifyFailure(peer, batch.serviceKey(), "peer push queue full");
            return false;
        }
        queue.scheduleDrain(peer);
        return true;
    }

    /**
     * 关闭推送线程池并清空队列；幂等。
     * <p>
     * 只关闭本类创建的推送执行器，不关闭 {@link ClusterPeerResolver}（由装配方统一关闭）。
     */
    @Override
    public void close() {
        pushExecutor.shutdownNow();
        peerQueues.clear();
    }

    /** 上报推送失败给监听器；回调异常被隔离，不影响推送线程。 */
    private void notifyFailure(String peer, ServiceKey serviceKey, String reason) {
        SyncPushFailureListener listener = this.failureListener;
        if (listener == null || serviceKey == null) {
            return;
        }
        try {
            listener.onPushFailed(peer, serviceKey, reason);
        } catch (RuntimeException ignored) {
            // 失败回调只做内存标记，异常必须隔离以免杀掉推送后台任务。
        }
    }

    /**
     * 单 peer 推送队列与排空状态：
     * <ul>
     *   <li>{@link #queue}：有界 {@link ArrayBlockingQueue}，容量来自配置；</li>
     *   <li>{@link #draining}：CAS 保证同一 peer 任意时刻最多只有一个后台任务在排空，
     *       避免并发发送乱序；</li>
     *   <li>排空采用非阻塞 poll 循环，队列空后再次检查 {@code isEmpty()} 防止丢唤醒。</li>
     * </ul>
     */
    private final class PeerQueue {
        /** 有界批次队列。 */
        private final BlockingQueue<SyncBatch> queue;
        /** 是否有后台任务正在排空该队列。 */
        private final AtomicBoolean draining = new AtomicBoolean(false);

        private PeerQueue(int capacity) {
            this.queue = new ArrayBlockingQueue<SyncBatch>(capacity);
        }

        private boolean offer(SyncBatch batch) {
            return queue.offer(batch);
        }

        /** 尝试提交后台排空任务；已有任务在跑时直接返回。 */
        private void scheduleDrain(final String peer) {
            if (!draining.compareAndSet(false, true)) {
                return;
            }
            try {
                pushExecutor.execute(new Runnable() {
                    @Override
                    public void run() {
                        drain(peer);
                    }
                });
            } catch (RejectedExecutionException rejected) {
                // 执行器已关闭：释放排空标记并丢弃队列，由上层摘要/快照兜底。
                draining.set(false);
                SyncBatch dropped = queue.poll();
                while (dropped != null) {
                    notifyFailure(peer, dropped.serviceKey(), "push executor rejected");
                    dropped = queue.poll();
                }
            }
        }

        /** 后台排空循环：逐批串行发送，失败则通知并继续处理后续批次。 */
        private void drain(String peer) {
            try {
                while (true) {
                    SyncBatch batch = queue.poll();
                    if (batch == null) {
                        draining.set(false);
                        // 释放标记后再检查一次队列，堵住 poll 与 draining=false 之间的入队窗口。
                        if (!queue.isEmpty() && draining.compareAndSet(false, true)) {
                            continue;
                        }
                        return;
                    }
                    boolean sent = sendBatch(peer, batch);
                    if (!sent) {
                        notifyFailure(peer, batch.serviceKey(), "cluster sync push failed or ack timeout");
                    }
                }
            } catch (RuntimeException unexpected) {
                // 防御性恢复：任何未预期异常都不能让 draining 永久卡在 true。
                draining.set(false);
            }
        }
    }

    /**
     * 通过 {@code ClusterSync} 双向流发送单个批次并等待对端 ack。
     * <p>
     * 局部流程：打开异步 bidi 流 → 发送一个只含该批次的 SyncFrame → 关闭请求流 →
     * 在 {@link #PUSH_ACK_TIMEOUT_MS} 内等待 responseObserver 完成；期间任何 ack 错误码、
     * onError 或超时都返回 false。
     */
    private boolean sendBatch(String peer, SyncBatch batch) {
        ManagedChannel channel = resolver.channel(peer);
        if (channel == null) {
            return false;
        }
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicReference<String> error = new AtomicReference<String>();
        final AtomicReference<ErrorCode> ackCode = new AtomicReference<ErrorCode>(ErrorCode.OK);
        StreamObserver<SyncAck> responseObserver = new StreamObserver<SyncAck>() {
            @Override
            public void onNext(SyncAck ack) {
                com.meepio.middleware.weaver.proto.ErrorCode protoCode = ack.getCode();
                if (protoCode != com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED) {
                    ackCode.set(GrpcErrorMapper.fromProto(protoCode));
                }
            }

            @Override
            public void onError(Throwable t) {
                error.set(t.getClass().getSimpleName() + ": " + t.getMessage());
                done.countDown();
            }

            @Override
            public void onCompleted() {
                done.countDown();
            }
        };
        try {
            ClusterServiceGrpc.ClusterServiceStub stub = ClusterServiceGrpc.newStub(channel)
                    .withDeadlineAfter(PUSH_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            StreamObserver<SyncFrame> requestObserver = stub.clusterSync(responseObserver);
            requestObserver.onNext(SyncFrame.newBuilder()
                    .setProtocolVersion(config.protocolVersion())
                    .addBatches(ClusterProtoMapper.toProto(batch))
                    .build());
            requestObserver.onCompleted();
        } catch (RuntimeException failure) {
            return false;
        }
        try {
            if (!done.await(PUSH_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                return false;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
        return error.get() == null && ackCode.get() == ErrorCode.OK;
    }
}
