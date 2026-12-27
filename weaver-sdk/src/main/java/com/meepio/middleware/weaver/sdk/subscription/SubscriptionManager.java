package com.meepio.middleware.weaver.sdk.subscription;

import com.google.protobuf.InvalidProtocolBufferException;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotStore;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotWriter;
import com.meepio.middleware.weaver.sdk.session.SessionListener;
import com.meepio.middleware.weaver.sdk.session.SessionManager;
import com.meepio.middleware.weaver.sdk.support.SdkErrors;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.view.ChunkAssembler;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import com.meepio.middleware.weaver.sdk.view.SnapshotIntegrityException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 订阅管理器：维护 “服务键 -> 单条订阅流” 的映射，支持多个监听器共享同一服务的推送流，
 * 并实现跨连接生命周期管理（重连清缓存、重建全部订阅流）与同步完整快照拉取。
 *
 * <p>核心职责：</p>
 * <ul>
 *   <li>{@link #subscribe(ServiceKey, ServiceViewListener)}：为服务创建或复用
 *       {@link ServiceSubscription}，添加监听器，并在同连接已有缓存视图时立即补发当前基线；</li>
 *   <li>{@link #unsubscribe}：移除监听器；最后一个监听器移除时关闭订阅流并释放该服务订阅资源；</li>
 *   <li>{@link #fetchServiceSnapshot(ServiceKey)}：同步拉取完整快照并校验（供业务主动补齐或诊断），
 *       成功后写入缓存并通知该服务的订阅监听器；</li>
 *   <li>{@link SessionListener}：会话建立/断开时统一驱动全部订阅流重置与重建，并在重连时清空缓存，
 *       保证版本二元组不跨连接使用。</li>
 * </ul>
 *
 * <p>并发模型：管理器锁 {@code lock} 串行化 “订阅增删、会话切换与缓存清空”，防止订阅建立与重连清理交错
 * 造成基线丢失或旧连接快照残留；持锁期间仅执行内存操作与非阻塞异步流创建，不等待 RPC 应答。
 * 锁顺序固定为 管理器锁 -> 订阅内部锁，订阅层不会反向获取管理器锁。</p>
 */
public final class SubscriptionManager implements SessionListener {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(SubscriptionManager.class);

    /** SDK 选项。 */
    private final SdkOptions options;
    /** 会话管理器：获取连接代次、异步 stub，并接收会话生命周期通知。 */
    private final SessionManager sessionManager;
    /** 客户端共享视图缓存。 */
    private final ServiceViewCache cache;
    /** 定时调度器：供订阅流重建与拉取重试使用。 */
    private final ScheduledExecutorService scheduler;
    /** 工作线程池：供异步完整快照拉取使用。 */
    private final ExecutorService worker;
    /** 单线程监听器回调执行器：保证通知顺序并隔离业务回调。 */
    private final Executor callbackExecutor;
    /** 磁盘快照存储：用于统计 stale 视图对外返回；磁盘缓存未启用时为 null。 */
    private final DiskSnapshotStore diskSnapshotStore;
    /** 磁盘快照异步写入器：在线快照接受后提交落盘；磁盘缓存未启用时为 null。 */
    private final DiskSnapshotWriter diskSnapshotWriter;

    /** 管理器状态锁：保护 closed 与 subscriptions 映射，并串行化会话切换与订阅增删。 */
    private final Object lock = new Object();
    /** 服务内部键 -> 订阅会话。 */
    private final Map<String, ServiceSubscription> subscriptions =
            new HashMap<String, ServiceSubscription>();
    /** 是否已关闭。 */
    private boolean closed;

    /**
     * 构造订阅管理器并注册为会话监听器。
     *
     * @param options          SDK 选项，不能为空
     * @param sessionManager   会话管理器，不能为空
     * @param cache            视图缓存，不能为空
     * @param scheduler        定时调度器，不能为空
     * @param worker           工作线程池，不能为空
     * @param callbackExecutor 单线程回调执行器，不能为空
     * @param diskSnapshotStore 磁盘快照存储，可为 null（磁盘缓存关闭）
     * @param diskSnapshotWriter 磁盘快照异步写入器，可为 null（磁盘缓存关闭）
     */
    public SubscriptionManager(SdkOptions options, SessionManager sessionManager, ServiceViewCache cache,
                               ScheduledExecutorService scheduler, ExecutorService worker,
                               Executor callbackExecutor, DiskSnapshotStore diskSnapshotStore,
                               DiskSnapshotWriter diskSnapshotWriter) {
        this.options = Objects.requireNonNull(options, "options");
        this.sessionManager = Objects.requireNonNull(sessionManager, "sessionManager");
        this.cache = Objects.requireNonNull(cache, "cache");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.worker = Objects.requireNonNull(worker, "worker");
        this.callbackExecutor = Objects.requireNonNull(callbackExecutor, "callbackExecutor");
        this.diskSnapshotStore = diskSnapshotStore;
        this.diskSnapshotWriter = diskSnapshotWriter;
        // 自动注册为会话监听器：重连时由 SessionManager 直接驱动订阅流重建。
        this.sessionManager.addListener(this);
    }

    /**
     * 订阅服务视图变化。
     *
     * <p>局部流程：校验服务键与监听器 -> 持锁获取或创建该服务的 {@link ServiceSubscription} ->
     * 添加监听器（重复监听器拒绝）-> 启动订阅流（若会话已就绪）-> 若同连接已有缓存视图则异步补发基线。</p>
     *
     * @param serviceKey 服务键，三元组字段不能为空
     * @param listener   视图监听器，不能为空
     * @return 订阅句柄；调用 {@link SubscriptionHandle#unsubscribe()} 取消本监听器
     * @throws IllegalArgumentException 服务键非法、监听器为 null 或同一监听器重复订阅同一服务时
     * @throws IllegalStateException    客户端已关闭时
     */
    public SubscriptionHandle subscribe(ServiceKey serviceKey, ServiceViewListener listener) {
        final String serviceKeyId = SdkKeys.serviceKeyId(serviceKey);
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        final ServiceSubscription subscription;
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("subscription manager is closed");
            }
            ServiceSubscription existing = subscriptions.get(serviceKeyId);
            if (existing == null) {
                // 新建订阅：初始未连接，startIfSessionReady 根据当前会话状态决定是否立刻开启流。
                subscription = new ServiceSubscription(options, sessionManager, cache, scheduler, worker,
                        callbackExecutor, serviceKey, diskSnapshotWriter);
                subscriptions.put(serviceKeyId, subscription);
                subscription.addListener(listener);
                // 与 onSessionEstablished 串行在同一把锁内：若连接已就绪则立即开流；
                // 否则等待 onSessionEstablished 统一开启，避免与缓存清空竞争导致基线丢失。
                subscription.startIfSessionReady();
            } else {
                if (!existing.addListener(listener)) {
                    throw new IllegalArgumentException(
                            "listener already subscribed to service " + serviceKeyId);
                }
                subscription = existing;
            }
            // 新监听器需要立即获得当前连接内已缓存的基线视图（若有）；重复版本由监听器维度去重。
            subscription.notifyListenerWithCachedView(listener);
        }
        return new Handle(serviceKey, serviceKeyId, listener);
    }

    /**
     * 移除监听器；最后一个监听器移除时关闭并移除该服务的订阅。
     *
     * @param serviceKey 服务键
     * @param listener   监听器
     */
    private void unsubscribe(ServiceKey serviceKey, ServiceViewListener listener) {
        final String serviceKeyId = SdkKeys.serviceKeyId(serviceKey);
        final ServiceSubscription toClose;
        synchronized (lock) {
            ServiceSubscription subscription = subscriptions.get(serviceKeyId);
            if (subscription == null) {
                return;
            }
            subscription.removeListener(listener);
            if (subscription.listenerCount() == 0) {
                subscriptions.remove(serviceKeyId);
                toClose = subscription;
            } else {
                toClose = null;
            }
        }
        if (toClose != null) {
            // 关闭操作在管理器锁外执行，避免取消流回调反向阻塞管理器。
            toClose.close();
        }
    }

    /**
     * 查询监听器当前是否仍绑定在活跃订阅上。
     *
     * @param serviceKeyId 服务内部键
     * @param listener     监听器
     * @return true 表示仍绑定
     */
    private boolean isListenerActive(String serviceKeyId, ServiceViewListener listener) {
        synchronized (lock) {
            ServiceSubscription subscription = subscriptions.get(serviceKeyId);
            return subscription != null && subscription.hasListener(listener);
        }
    }

    /**
     * 读取指定服务当前缓存视图。
     *
     * @param serviceKey 服务键，不能为空
     * @return 当前视图快照；尚未收到基线、连接切换清空或服务不存在时返回 null
     */
    public ServiceViewSnapshot getServiceView(ServiceKey serviceKey) {
        SdkKeys.validateServiceKey(serviceKey);
        ServiceViewSnapshot snapshot = cache.get(serviceKey);
        if (snapshot != null && snapshot.isStale() && diskSnapshotStore != null) {
            // 只有业务显式开启 allowStaleOnStartup 才会存在 stale 条目：记录对外返回次数与最大陈旧年龄。
            diskSnapshotStore.recordStaleViewServed(snapshot.wroteAtMs());
        }
        return snapshot;
    }

    /**
     * 同步拉取完整服务快照：阻塞调用方直到分片全部接收校验完成或超时/失败。
     *
     * <p>局部流程：校验客户端状态与连接 -> 发起带超时 deadline 的
     * {@code FetchServiceSnapshot} 流 -> 本地独立分片重组并校验 SHA-256、解析 {@link ServiceView} ->
     * 等待完成（锁外阻塞，不持有任何内部锁）-> 再次确认连接代次未变化 ->
     * 严格更新写入缓存并按当前代次通知订阅监听器。</p>
     *
     * <p>注意：本方法会阻塞调用线程（最长约 {@code rpcTimeoutMs + 1s}），禁止在 SDK 回调线程或
     * gRPC 回调线程中调用。</p>
     *
     * @param serviceKey 服务键，三元组字段不能为空
     * @return 拉取并应用后的当前视图（若期间已有更新推送则返回缓存中更新版本）
     * @throws IllegalArgumentException 服务键非法时
     * @throws RegistryException        未连接、超时、连接切换或响应完整性校验失败时
     */
    public ServiceViewSnapshot fetchServiceSnapshot(ServiceKey serviceKey) {
        final String serviceKeyId = SdkKeys.serviceKeyId(serviceKey);
        final DiscoveryServiceGrpc.DiscoveryServiceStub stub;
        final long generation;
        synchronized (lock) {
            if (closed) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "client is closed");
            }
            if (!sessionManager.isReady()) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "session is not connected");
            }
            stub = sessionManager.currentStub();
            generation = sessionManager.currentGeneration();
        }
        if (stub == null || generation <= 0L) {
            throw new RegistryException(ErrorCode.UNAVAILABLE, "session is not connected");
        }
        FetchServiceSnapshotRequest request = FetchServiceSnapshotRequest.newBuilder()
                .setServiceKey(serviceKey)
                .setProtocolVersion(options.protocolVersion())
                .build();
        SyncFetchCollector collector = new SyncFetchCollector(serviceKey, options.maxSnapshotChunks());
        try {
            stub.withDeadlineAfter(options.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                    .fetchServiceSnapshot(request, collector);
        } catch (RuntimeException failure) {
            throw SdkErrors.fromThrowable(failure);
        }
        // 等待阈值略大于 RPC deadline，正常由 deadline 触发 onError 唤醒；额外兜底防极端调度延迟。
        if (!collector.await(options.rpcTimeoutMs() + 1_000L)) {
            collector.markTimedOut();
            throw new RegistryException(ErrorCode.TIMEOUT, "fetch snapshot timed out");
        }
        Throwable failure = collector.failure();
        if (failure != null) {
            if (failure instanceof RegistryException) {
                throw (RegistryException) failure;
            }
            throw new RegistryException(ErrorCode.INTERNAL,
                    "invalid snapshot response: " + failureMessage(failure));
        }
        ServiceViewSnapshot snapshot = collector.result();
        if (snapshot == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "empty snapshot response");
        }
        // 应用阶段持管理器锁：与 onSessionEstablished 的 cache.clear 串行，避免旧连接快照写入新连接缓存。
        synchronized (lock) {
            if (closed) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "client is closed");
            }
            if (sessionManager.currentGeneration() != generation || !sessionManager.isReady()) {
                throw new RegistryException(ErrorCode.UNAVAILABLE,
                        "session changed during snapshot fetch");
            }
            boolean accepted = cache.putIfNewer(snapshot);
            if (accepted) {
                // 落盘为非阻塞内存提交（专用单线程异步写），不会延长持锁时间。
                if (diskSnapshotWriter != null) {
                    diskSnapshotWriter.submit(snapshot);
                }
                ServiceSubscription subscription = subscriptions.get(serviceKeyId);
                if (subscription != null) {
                    subscription.enqueueNotificationsIfCurrent(generation, snapshot);
                }
            }
        }
        // 若拉取期间推送已把缓存推进到更新版本，返回更新版本避免向调用方返回旧视图。
        ServiceViewSnapshot latest = cache.get(serviceKey);
        // 只接受在线版本比较：若期间发生重连清空且只剩 stale 兜底，不能把陈旧视图当结果返回。
        if (latest != null && !latest.isStale() && latest.version().compareTo(snapshot.version()) >= 0) {
            return latest;
        }
        return snapshot;
    }

    /**
     * 会话建立/重连成功：清空旧连接缓存并对全部订阅重建推送流。
     *
     * <p>清理缓存必须与订阅建立/订阅流重置在同一临界区完成：避免重连期间新订阅读到旧连接版本，
     * 或旧连接迟到的快照残留到新连接基线。</p>
     *
     * @param generation 新连接代次
     * @param resumed    是否成功恢复旧会话（不影响订阅：订阅流始终需要重新打开）
     * @param initial    是否首次连接
     */
    @Override
    public void onSessionEstablished(long generation, boolean resumed, boolean initial) {
        synchronized (lock) {
            if (closed) {
                return;
            }
            // 版本二元组只在同一接入节点、同一连接内有效：清空旧连接的在线视图，以首帧快照重建基线；
            // 保留冷启动加载的 stale 兜底条目（若有），直到首帧在线快照将其无条件覆盖。
            cache.clearOnline();
            for (ServiceSubscription subscription : subscriptions.values()) {
                try {
                    subscription.onSessionEstablished(generation);
                } catch (RuntimeException failure) {
                    // 单个订阅失败不影响其它服务订阅建立。
                    LOGGER.warn("reset subscription on session established failed: {}", failure.getMessage());
                }
            }
        }
    }

    /**
     * 会话断开：取消全部订阅流并清理在途拉取状态，等待重连成功后的统一重建。
     *
     * @param generation 断开的连接代次
     * @param cause      断开原因
     */
    @Override
    public void onSessionLost(long generation, Throwable cause) {
        synchronized (lock) {
            if (closed) {
                return;
            }
            for (ServiceSubscription subscription : subscriptions.values()) {
                try {
                    subscription.onSessionLost(generation);
                } catch (RuntimeException failure) {
                    LOGGER.warn("reset subscription on session lost failed: {}", failure.getMessage());
                }
            }
        }
    }

    /**
     * 关闭订阅管理器：从会话监听器移除、关闭全部订阅流与后台任务、清空视图缓存。幂等。
     */
    public void close() {
        final List<ServiceSubscription> toClose;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = new ArrayList<ServiceSubscription>(subscriptions.values());
            subscriptions.clear();
        }
        sessionManager.removeListener(this);
        for (ServiceSubscription subscription : toClose) {
            try {
                subscription.close();
            } catch (RuntimeException failure) {
                LOGGER.warn("close subscription failed: {}", failure.getMessage());
            }
        }
        cache.clear();
    }

    /** 异常消息兜底：message 为空时退回类名，保证错误描述可读。 */
    private static String failureMessage(Throwable failure) {
        String message = failure.getMessage();
        return message == null || message.isEmpty() ? failure.getClass().getSimpleName() : message;
    }

    /**
     * 订阅句柄实现：只移除自身绑定的监听器，重复取消幂等。
     */
    private final class Handle implements SubscriptionHandle {
        /** 服务键。 */
        private final ServiceKey serviceKey;
        /** 服务内部键。 */
        private final String serviceKeyId;
        /** 绑定监听器。 */
        private final ServiceViewListener listener;
        /** 是否尚未执行取消（避免重复触发移除流程）。 */
        private volatile boolean active = true;

        private Handle(ServiceKey serviceKey, String serviceKeyId, ServiceViewListener listener) {
            this.serviceKey = serviceKey;
            this.serviceKeyId = serviceKeyId;
            this.listener = listener;
        }

        @Override
        public void unsubscribe() {
            if (!active) {
                return;
            }
            active = false;
            SubscriptionManager.this.unsubscribe(serviceKey, listener);
        }

        @Override
        public boolean isActive() {
            return active && isListenerActive(serviceKeyId, listener);
        }
    }

    /**
     * 同步快照拉取收集器：把分片流重组为完整快照，元数据/校验和/解析失败或流错误时
     * 立即记录首个失败并释放等待线程（fail-closed）。
     */
    private static final class SyncFetchCollector implements StreamObserver<ServiceSnapshotChunk> {
        /** 请求服务键：用于校验每个分片与最终 payload 属于该服务。 */
        private final ServiceKey serviceKey;
        /** 本次拉取独占分片重组器。 */
        private final ChunkAssembler assembler;
        /** 等待流终止或本地失败的计数锁。 */
        private final CountDownLatch latch = new CountDownLatch(1);
        /** 是否已终止（成功、失败或超时），用于忽略终止后的迟到回调。 */
        private boolean finished;
        /** 是否已记录首个分片的版本与摘要。 */
        private boolean metaSet;
        private long apRev;
        private long cpRev;
        private String viewDigest = "";
        /** 完整快照结果；成功时非空。 */
        private ServiceViewSnapshot result;
        /** 首个失败原因；失败时非空。 */
        private Throwable failure;

        private SyncFetchCollector(ServiceKey serviceKey, int maxChunks) {
            this.serviceKey = serviceKey;
            this.assembler = new ChunkAssembler(maxChunks);
        }

        @Override
        public void onNext(ServiceSnapshotChunk chunk) {
            synchronized (this) {
                if (finished) {
                    return;
                }
                try {
                    if (!SdkKeys.sameServiceKey(serviceKey, chunk.getServiceKey())) {
                        throw new SnapshotIntegrityException("snapshot chunk service key mismatch");
                    }
                    if (!metaSet) {
                        metaSet = true;
                        apRev = chunk.getApRev();
                        cpRev = chunk.getCpRev();
                        viewDigest = chunk.getViewDigest();
                    } else if (apRev != chunk.getApRev() || cpRev != chunk.getCpRev()) {
                        throw new SnapshotIntegrityException("inconsistent version across snapshot chunks");
                    }
                    byte[] payload = assembler.addChunk(chunk.getSnapshotId(), chunk.getChunkIndex(),
                            chunk.getChunkCount(), chunk.getChecksum(), chunk.getPayload().toByteArray());
                    if (payload != null) {
                        ServiceView view = ServiceView.parseFrom(payload);
                        if (!SdkKeys.sameServiceKey(serviceKey, view.getServiceKey())) {
                            throw new SnapshotIntegrityException("snapshot payload service key mismatch");
                        }
                        result = new ServiceViewSnapshot(view, new ViewVersion(apRev, cpRev), viewDigest);
                    }
                } catch (SnapshotIntegrityException | InvalidProtocolBufferException invalid) {
                    // 分片损坏或视图无法解析：立即终止等待并返回错误，后续分片全部忽略。
                    assembler.reset();
                    failure = invalid;
                    finished = true;
                    latch.countDown();
                }
            }
        }

        @Override
        public void onError(Throwable streamFailure) {
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                failure = streamFailure == null
                        ? new RegistryException(ErrorCode.INTERNAL, "snapshot stream failed") : streamFailure;
                assembler.reset();
                latch.countDown();
            }
        }

        @Override
        public void onCompleted() {
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                if (failure == null && result == null) {
                    failure = new SnapshotIntegrityException(
                            "snapshot stream completed without complete payload");
                }
                assembler.reset();
                latch.countDown();
            }
        }

        /** 等待完成；被中断时恢复中断标记并返回 UNAVAILABLE 异常。 */
        boolean await(long timeoutMs) {
            try {
                return latch.await(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new RegistryException(ErrorCode.UNAVAILABLE, "interrupted while waiting for snapshot");
            }
        }

        /** 超时后标记终止，后续迟到回调全部忽略。 */
        synchronized void markTimedOut() {
            if (!finished) {
                finished = true;
                failure = new RegistryException(ErrorCode.TIMEOUT, "fetch snapshot timed out");
                assembler.reset();
            }
        }

        synchronized ServiceViewSnapshot result() {
            return result;
        }

        synchronized Throwable failure() {
            return failure;
        }
    }
}
