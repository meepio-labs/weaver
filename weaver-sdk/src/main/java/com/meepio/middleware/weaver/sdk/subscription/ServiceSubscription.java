package com.meepio.middleware.weaver.sdk.subscription;

import com.google.protobuf.InvalidProtocolBufferException;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.FetchServiceSnapshotRequest;
import com.meepio.middleware.weaver.proto.PushMode;
import com.meepio.middleware.weaver.proto.PushType;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.proto.ServiceSnapshotChunk;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.proto.SnapshotFrame;
import com.meepio.middleware.weaver.proto.SubscribeRequest;
import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotWriter;
import com.meepio.middleware.weaver.sdk.session.SessionManager;
import com.meepio.middleware.weaver.sdk.support.Backoff;
import com.meepio.middleware.weaver.sdk.support.SdkErrors;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.view.ChunkAssembler;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import com.meepio.middleware.weaver.sdk.view.SnapshotIntegrityException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 单个服务键的订阅会话：维护 {@code Subscribe} 服务端推送流、完整快照分片重组、
 * 推送版本过滤、{@code need_snapshot} 触发的主动快照拉取（single-flight + 退避重试），
 * 以及向监听器按版本顺序分发视图快照。
 *
 * <p>核心语义（与设计基线 §5/§9/§11 对齐）：</p>
 * <ul>
 *   <li><strong>完整快照是唯一可信基线</strong>：推送帧按分片重组，集齐后校验 SHA-256 并解析
 *       {@link ServiceView}；M1 不应用 DELTA，收到 DELTA 或未知类型一律回退为主动拉取完整快照；</li>
 *   <li><strong>版本二元组只在当前连接内有效</strong>：仅当快照版本按字典序 {@code (apRev, cpRev)}
 *       严格更新时才写入缓存并分发；连接重连后由 {@link SubscriptionManager} 清空缓存并重置本对象，
 *       新连接首帧快照重新建立基线；</li>
 *   <li><strong>needSnapshot 单飞与防风暴</strong>：同一时刻最多一个异步快照拉取在途或等待退避重试，
 *       重复的 {@code need_snapshot} 帧被合并；失败按指数退避 + 抖动重试，不阻塞推送回调线程；</li>
 *   <li><strong>回调隔离</strong>：监听器回调统一投递到单线程 callbackExecutor 串行执行，
 *       既保证同一监听器的版本顺序，也避免业务回调阻塞 gRPC 回调线程；</li>
 *   <li><strong>旧流隔离</strong>：每次开启流分配递增 {@code streamToken}，重连或重建流后旧流的
 *       onNext/onError/onCompleted 全部丢弃，不会污染新流状态。</li>
 * </ul>
 *
 * <p>锁顺序：本类内部锁 {@code lock} 为叶子锁，绝不在持锁时调用外部回调；监听器回调在锁外执行。
 * {@link SubscriptionManager} 可持自身锁调用本类生命周期方法，本类不会反向获取管理器锁，避免死锁。</p>
 */
final class ServiceSubscription {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ServiceSubscription.class);

    /** SDK 启动选项（协议版本、客户端标识、重试与超时参数）。 */
    private final SdkOptions options;
    /**
     * 会话管理器：提供当前连接的异步 stub 与代次信息。
     *
     * <p>仅用于开启订阅流、快照拉取及代次校验；本类不会主动重连或发送会话帧。</p>
     */
    private final SessionManager sessionManager;
    /** 客户端视图缓存：与客户端其它订阅共享同一服务视图基线。 */
    private final ServiceViewCache cache;
    /** 定时调度器：承载流重建退避与快照拉取重试任务。 */
    private final ScheduledExecutorService scheduler;
    /** 工作线程池：承载异步快照拉取，避免占用 gRPC 回调线程或调度线程。 */
    private final ExecutorService worker;
    /** 回调执行器：单线程串行执行监听器通知与快照分发。 */
    private final Executor callbackExecutor;
    /** 磁盘快照异步写入器：在线快照被接受且代次确认后提交落盘；磁盘缓存关闭时为 null。 */
    private final DiskSnapshotWriter diskSnapshotWriter;
    /** 订阅的服务键（不可变）。 */
    private final ServiceKey serviceKey;
    /** 服务键规范化内部键（用于日志与监听器去重表）。 */
    private final String serviceKeyId;
    /** 推送流重建退避策略（共享实例，随机源线程安全）。 */
    private final Backoff streamBackoff;
    /** 异步快照拉取重试退避策略。 */
    private final Backoff fetchBackoff;

    /** 订阅内部状态锁：保护代次、token、重试句柄、分片重组器等可变状态。 */
    private final Object lock = new Object();
    /** 监听器列表：写时复制，通知遍历无需加锁。 */
    private final CopyOnWriteArrayList<ServiceViewListener> listeners =
            new CopyOnWriteArrayList<ServiceViewListener>();
    /** 每个监听器最近一次已分发版本：仅在单线程 callbackExecutor 中读写，用于同版本去重与乱序过滤。 */
    private final ConcurrentMap<ServiceViewListener, DeliveredState> deliveredStates =
            new ConcurrentHashMap<ServiceViewListener, DeliveredState>();
    /** 推送流快照分片重组器：仅服务于当前流的完整快照推送。 */
    private final ChunkAssembler assembler;

    /** 是否已关闭（取消订阅或客户端关闭）：关闭后所有回调与重试任务立即失效。 */
    private boolean closed;
    /** 当前连接代次；0 表示尚未建立可用会话。 */
    private long currentGeneration;
    /** 当前推送流 token：每次打开/断开流递增，用于丢弃旧流回调。 */
    private long streamToken;
    /** 当前异步快照拉取 token：每次发起/重置递增，用于丢弃旧拉取结果。 */
    private long fetchToken;
    /** 推送流连续失败次数（成功收到推送帧后清零）。 */
    private int streamAttempt;
    /** 异步快照拉取连续失败次数（成功后清零）。 */
    private int fetchAttempt;
    /** 是否存在在途异步快照拉取（single-flight 标记）。 */
    private boolean fetchInFlight;
    /** 当前活跃推送流的请求侧观察者引用，用于取消流。 */
    private ClientCallStreamObserver<SubscribeRequest> activeCall;
    /** 已排期的推送流重建任务；null 表示无排期。 */
    private ScheduledFuture<?> streamRetryFuture;
    /** 已排期的异步快照拉取重试任务；null 表示无排期。 */
    private ScheduledFuture<?> fetchRetryFuture;

    /**
     * 构造单服务订阅会话（由 {@link SubscriptionManager} 创建，初始未连接）。
     *
     * @param options          SDK 选项，不能为空
     * @param sessionManager   会话管理器，不能为空
     * @param cache            视图缓存，不能为空
     * @param scheduler        定时调度器，不能为空
     * @param worker           工作线程池，不能为空
     * @param callbackExecutor 单线程回调执行器，不能为空
     * @param serviceKey       订阅的服务键，不能为空
     * @param diskSnapshotWriter 磁盘快照异步写入器，可为 null（磁盘缓存关闭）
     */
    ServiceSubscription(SdkOptions options, SessionManager sessionManager, ServiceViewCache cache,
                        ScheduledExecutorService scheduler, ExecutorService worker, Executor callbackExecutor,
                        ServiceKey serviceKey, DiskSnapshotWriter diskSnapshotWriter) {
        this.options = options;
        this.sessionManager = sessionManager;
        this.cache = cache;
        this.scheduler = scheduler;
        this.worker = worker;
        this.callbackExecutor = callbackExecutor;
        this.diskSnapshotWriter = diskSnapshotWriter;
        this.serviceKey = serviceKey;
        this.serviceKeyId = SdkKeys.serviceKeyId(serviceKey);
        this.streamBackoff = new Backoff(options.retryInitialDelayMs(), options.retryMaxDelayMs());
        this.fetchBackoff = new Backoff(options.retryInitialDelayMs(), options.retryMaxDelayMs());
        this.assembler = new ChunkAssembler(options.maxSnapshotChunks());
    }

    /**
     * 添加监听器。
     *
     * @param listener 监听器，不能为空
     * @return true 表示添加成功；false 表示同一监听器已存在
     */
    boolean addListener(ServiceViewListener listener) {
        return listeners.addIfAbsent(listener);
    }

    /**
     * 移除监听器并清理其已分发版本记录。
     *
     * @param listener 监听器，可为 null
     * @return true 表示移除成功
     */
    boolean removeListener(ServiceViewListener listener) {
        if (listener == null) {
            return false;
        }
        deliveredStates.remove(listener);
        return listeners.remove(listener);
    }

    /** @return 当前绑定监听器数量（管理器据此判断是否关闭订阅） */
    int listenerCount() {
        return listeners.size();
    }

    /**
     * 判断指定监听器是否仍绑定在本订阅上。
     *
     * @param listener 监听器，可为 null
     * @return true 表示监听器当前仍绑定
     */
    boolean hasListener(ServiceViewListener listener) {
        return listener != null && listeners.contains(listener);
    }

    /** @return 是否已关闭 */
    boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    /** @return 服务键（用于诊断/日志） */
    ServiceKey serviceKey() {
        return serviceKey;
    }

    /**
     * 若当前已有可用会话则立刻启动订阅流；用于 “先订阅后 start()” 场景。
     *
     * <p>若会话尚未建立（代次为 0），则保持等待，待 {@code SessionManager} 触发
     * {@link #onSessionEstablished(long)} 时自动开启。</p>
     */
    void startIfSessionReady() {
        long generation = sessionManager.currentGeneration();
        if (generation > 0L && sessionManager.isReady()) {
            onSessionEstablished(generation);
        }
    }

    /**
     * 会话建立/重连成功：重置旧连接状态并在新连接上建立订阅流。
     *
     * <p>局部流程：校验未关闭且代次未重复 -> 取消旧流/退避任务、重置分片重组器与拉取状态 ->
     * 记录新代次 -> 调用 {@link #openStream(long)} 打开新的 {@code Subscribe} 流。</p>
     *
     * @param generation 新连接代次（来自 {@code SessionManager}）
     */
    void onSessionEstablished(long generation) {
        ClientCallStreamObserver<SubscribeRequest> staleCall;
        synchronized (lock) {
            if (closed || currentGeneration == generation) {
                return;
            }
            staleCall = resetStateLocked();
            currentGeneration = generation;
            streamAttempt = 0;
            fetchAttempt = 0;
        }
        cancelCall(staleCall, "session reestablished");
        openStream(generation);
    }

    /**
     * 会话断开：取消当前推送流、重置装配器与在途拉取状态，等待下一次 {@link #onSessionEstablished(long)}。
     *
     * <p>断线期间不安排本地重试：重连由 {@code SessionManager} 统一负责，
     * 重连成功后新代次会重新打开全部订阅流，避免双重重连风暴。</p>
     *
     * @param generation 断开的连接代次
     */
    void onSessionLost(long generation) {
        ClientCallStreamObserver<SubscribeRequest> staleCall;
        synchronized (lock) {
            if (closed || generation != currentGeneration) {
                return;
            }
            currentGeneration = 0L;
            staleCall = resetStateLocked();
        }
        cancelCall(staleCall, "session lost");
    }

    /**
     * 关闭订阅：幂等取消推送流、待执行重试任务，清理分片与监听器分发状态。
     */
    void close() {
        ClientCallStreamObserver<SubscribeRequest> staleCall;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            currentGeneration = 0L;
            staleCall = resetStateLocked();
        }
        cancelCall(staleCall, "subscription closed");
        listeners.clear();
        deliveredStates.clear();
    }

    /**
     * 重置连接相关状态（不改变 closed/currentGeneration）：取回旧流引用、递增 token、
     * 清空分片重组器与拉取单飞标记、取消所有退避任务。
     *
     * @return 需要在锁外取消的旧流请求观察者
     */
    private ClientCallStreamObserver<SubscribeRequest> resetStateLocked() {
        ClientCallStreamObserver<SubscribeRequest> oldCall = activeCall;
        activeCall = null;
        streamToken++;
        fetchToken++;
        assembler.reset();
        fetchInFlight = false;
        cancelFuture(streamRetryFuture);
        streamRetryFuture = null;
        cancelFuture(fetchRetryFuture);
        fetchRetryFuture = null;
        return oldCall;
    }

    /**
     * 在指定连接代次上打开订阅流。
     *
     * <p>局部流程：持锁校验代次与连接就绪 -> 递增 streamToken -> 基于当前缓存版本构造
     * {@link SubscribeRequest} -> 锁外调用异步 {@code stub.subscribe}；若同步失败则按流断开处理。</p>
     *
     * @param generation 目标连接代次
     */
    private void openStream(final long generation) {
        final long token;
        final SubscribeRequest request;
        final com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc.DiscoveryServiceStub stub;
        synchronized (lock) {
            if (closed || generation != currentGeneration) {
                return;
            }
            if (!sessionManager.isReady() || sessionManager.currentGeneration() != generation) {
                // 连接已不可用：等待 SessionManager 的会话生命周期通知，不在此处空转重试。
                return;
            }
            stub = sessionManager.currentStub();
            if (stub == null) {
                // 连接元数据尚未就绪（极短竞争窗口）：按退避再试，避免永久无流。
                scheduleStreamRetryLocked(generation);
                return;
            }
            token = ++streamToken;
            SubscribeRequest.Builder builder = SubscribeRequest.newBuilder()
                    .setServiceKey(serviceKey)
                    .setProtocolVersion(options.protocolVersion())
                    // M1 固定请求纯完整快照模式；DELTA 在 M2 由服务端开关灰度启用。
                    .setPushMode(PushMode.SNAPSHOT_ONLY)
                    .setClientId(options.clientId());
            ServiceViewSnapshot cached = cache.get(serviceKey);
            if (cached != null && !cached.isStale()) {
                // 同一连接内重建流时上报已知版本，便于服务端按需裁剪；连接切换后缓存已清空为 0。
                // stale 磁盘兜底视图禁止参与版本比较与已知版本上报，必须等首帧在线快照重建基线。
                builder.setKnownApRev(cached.apRev()).setKnownCpRev(cached.cpRev());
            }
            request = builder.build();
        }
        SubscribeObserver observer = new SubscribeObserver(generation, token);
        try {
            // 异步 server-stream 调用立即返回，真正的请求帧由 gRPC 在流启动后自动发送。
            stub.subscribe(request, observer);
        } catch (RuntimeException failure) {
            handleStreamTerminated(generation, token, failure);
        }
    }

    /**
     * 处理推送流终止（onError / onCompleted / 同步调用异常）。
     *
     * <p>仅当终止的是当前会话的当前流时才生效：清空当前流引用与重组器、递增 token 使后续迟到回调失效；
     * 若会话仍在当前连接上（说明只是单条订阅流故障），按退避安排重建；
     * 若连接本身已变化，则交由会话生命周期回调驱动，避免在断线期间制造重试风暴。</p>
     *
     * @param generation 流所属连接代次
     * @param token      流 token
     * @param cause      终止原因，正常完成时为 null
     */
    private void handleStreamTerminated(long generation, long token, Throwable cause) {
        synchronized (lock) {
            if (closed || generation != currentGeneration || token != streamToken) {
                return;
            }
            activeCall = null;
            assembler.reset();
            // 递增 token，保证这条流之后迟到的 onNext/onError 不会再影响新流。
            streamToken++;
            if (cause != null && LOGGER.isDebugEnabled()) {
                LOGGER.debug("subscribe stream terminated for {}: {}", serviceKeyId, cause.toString());
            }
            if (sessionManager.currentGeneration() != generation || !sessionManager.isReady()) {
                // 连接已断开或代次变化：等待 onSessionLost/onSessionEstablished 统一处理。
                return;
            }
            scheduleStreamRetryLocked(generation);
        }
    }

    /**
     * 安排推送流重建（持锁调用）：使用指数退避 + 抖动延迟，已有排期时不重复提交。
     *
     * @param generation 目标连接代次
     */
    private void scheduleStreamRetryLocked(final long generation) {
        if (closed || generation != currentGeneration || streamRetryFuture != null) {
            return;
        }
        if (!sessionManager.isReady() || sessionManager.currentGeneration() != generation) {
            return;
        }
        final int attempt = streamAttempt++;
        long delayMs = streamBackoff.delayForAttempt(attempt);
        try {
            streamRetryFuture = scheduler.schedule(new Runnable() {
                @Override
                public void run() {
                    synchronized (lock) {
                        if (closed || generation != currentGeneration) {
                            streamRetryFuture = null;
                            return;
                        }
                        streamRetryFuture = null;
                    }
                    openStream(generation);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException rejected) {
            // 调度器已关闭（客户端关闭中）：不再重试。
            LOGGER.debug("skip subscribe stream retry because scheduler is shutdown");
        }
    }

    /**
     * 处理推送帧（在 gRPC 流回调线程执行）。
     *
     * <p>处理分支：</p>
     * <ol>
     *   <li>代次/token 校验：旧连接或旧流帧直接丢弃；收到任意帧即重置流失败计数；</li>
     *   <li>{@code need_snapshot=true}、DELTA 类型、未知类型、缺少快照 body：触发异步完整快照拉取；</li>
     *   <li>完整快照分片：若版本不新于缓存则整帧丢弃；否则交给 {@link ChunkAssembler} 重组，
     *       完整性异常或反序列化失败时重置并回退到完整快照拉取；</li>
     *   <li>分片集齐并解析成功后构造 {@link ServiceViewSnapshot} 应用并分发。</li>
     * </ol>
     *
     * @param generation 流所属连接代次
     * @param token      流 token
     * @param push       推送帧
     */
    private void handlePush(long generation, long token, ServicePush push) {
        boolean needFetch = false;
        ServiceViewSnapshot completed = null;
        synchronized (lock) {
            if (closed || generation != currentGeneration || token != streamToken) {
                return;
            }
            // 流收到有效数据，重建退避计数归零。
            streamAttempt = 0;
            if (push == null) {
                needFetch = true;
            } else if (!SdkKeys.sameServiceKey(serviceKey, push.getServiceKey())) {
                // 服务端串流错误：忽略错服务帧，不污染本服务视图。
                LOGGER.warn("ignore push for mismatched service key on {}", serviceKeyId);
                return;
            } else if (push.getNeedSnapshot() || push.getPushType() == PushType.DELTA) {
                // M1 不解释 DELTA；轻量通知帧直接回退完整快照拉取。
                needFetch = true;
            } else if (push.getPushType() != PushType.SNAPSHOT
                    || push.getBodyCase() != ServicePush.BodyCase.SNAPSHOT) {
                needFetch = true;
            } else {
                SnapshotFrame frame = push.getSnapshot();
                ViewVersion version = new ViewVersion(push.getApRev(), push.getCpRev());
                ServiceViewSnapshot cached = cache.get(serviceKey);
                if (cached != null && !cached.isStale()
                        && cached.version().compareTo(version) >= 0) {
                    // 旧版本或重复版本：整帧丢弃，避免重置正在进行的更新快照重组。
                    // stale 磁盘视图不参与版本比较：无论其记录版本多大，都必须允许首帧在线快照覆盖。
                    return;
                }
                try {
                    byte[] payload = assembler.addChunk(frame.getSnapshotId(), frame.getChunkIndex(),
                            frame.getChunkCount(), frame.getChecksum(), frame.getPayload().toByteArray());
                    if (payload != null) {
                        ServiceView view = ServiceView.parseFrom(payload);
                        if (!SdkKeys.sameServiceKey(serviceKey, view.getServiceKey())) {
                            throw new SnapshotIntegrityException("snapshot service key mismatch");
                        }
                        completed = new ServiceViewSnapshot(view, version, push.getViewDigest());
                    }
                } catch (SnapshotIntegrityException | InvalidProtocolBufferException failure) {
                    // 分片损坏/服务端视图结构异常：放弃本轮重组并拉取完整快照兜底。
                    LOGGER.warn("snapshot chunk invalid for {}, fallback to full fetch: {}",
                            serviceKeyId, failure.getMessage());
                    needFetch = true;
                    completed = null;
                }
            }
        }
        if (needFetch) {
            triggerSnapshotFetch(generation);
        } else if (completed != null) {
            applySnapshot(generation, completed);
        }
    }

    /**
     * 应用订阅流或异步拉取得到的完整快照。
     *
     * <p>局部流程：持锁校验未关闭且连接代次一致 -> 校验会话代次 -> 严格更新才写缓存 ->
     * 二次确认会话代次未变化（途中若连接切换则回滚本条写入，避免污染新连接基线）-> 入队监听器通知。</p>
     *
     * @param generation 快照所属连接代次
     * @param snapshot   完整视图快照
     * @return true 表示被接受为新版本；false 表示连接已变化或版本不新
     */
    private boolean applySnapshot(long generation, ServiceViewSnapshot snapshot) {
        synchronized (lock) {
            if (closed || generation != currentGeneration
                    || sessionManager.currentGeneration() != generation || !sessionManager.isReady()) {
                return false;
            }
            boolean accepted = cache.putIfNewer(snapshot);
            if (!accepted) {
                return false;
            }
            // 写入与连接切换的竞争保护：若这期间连接已切换，则回滚本条并交给新连接首帧基线。
            if (sessionManager.currentGeneration() != generation) {
                cache.removeIfSame(serviceKey, snapshot);
                return false;
            }
            if (diskSnapshotWriter != null) {
                // 非阻塞提交异步落盘：同一服务后续更高版本会合并覆盖，不影响在线分发顺序。
                diskSnapshotWriter.submit(snapshot);
            }
            enqueueNotifications(generation, snapshot);
            return true;
        }
    }

    /**
     * 外部（{@link SubscriptionManager} 同步拉取）已写入缓存的快照：按当前代次分发通知。
     *
     * <p>用于避免管理器重复实现版本去重与分发逻辑；若订阅已关闭或代次已变化则静默忽略。</p>
     *
     * @param generation 快照所属连接代次
     * @param snapshot   已写入缓存的快照
     */
    void enqueueNotificationsIfCurrent(long generation, ServiceViewSnapshot snapshot) {
        synchronized (lock) {
            if (closed || generation != currentGeneration) {
                return;
            }
            enqueueNotifications(generation, snapshot);
        }
    }

    /**
     * 为新加入的监听器推送一次当前缓存快照（若存在）。
     *
     * <p>订阅建立时服务端首帧快照可能已在缓存中（例如同连接内重复订阅同一服务），
     * 此时需要让新监听器立即拿到当前基线，而不依赖下一次变更推送。</p>
     *
     * @param listener 新监听器
     */
    void notifyListenerWithCachedView(final ServiceViewListener listener) {
        final long generation;
        final ServiceViewSnapshot cached;
        synchronized (lock) {
            if (closed || currentGeneration <= 0L) {
                return;
            }
            generation = currentGeneration;
            cached = cache.get(serviceKey);
            // 监听器只接收在线基线：stale 兜底视图仅通过 getServiceView 在冷启动阶段对业务可见。
            if (cached == null || cached.isStale()) {
                return;
            }
        }
        enqueueForListener(generation, cached, listener);
    }

    /**
     * 异步快照拉取：由 {@code need_snapshot} 帧或损坏分片触发，single-flight 控制。
     *
     * @param generation 当前连接代次
     */
    private void triggerSnapshotFetch(final long generation) {
        final long token;
        synchronized (lock) {
            if (closed || generation != currentGeneration) {
                return;
            }
            if (fetchInFlight || fetchRetryFuture != null) {
                // 已在拉取或已排期退避重试：合并本次请求，防止拉取风暴。
                return;
            }
            fetchInFlight = true;
            token = ++fetchToken;
        }
        try {
            worker.execute(new Runnable() {
                @Override
                public void run() {
                    executeAsyncFetch(generation, token);
                }
            });
        } catch (RejectedExecutionException rejected) {
            finishFetchFailure(generation, token,
                    new RegistryException(ErrorCode.UNAVAILABLE, "worker is shutdown"));
        }
    }

    /**
     * 在工作线程执行一次异步完整快照拉取（带 RPC 超时）。
     *
     * @param generation 发起拉取时的连接代次
     * @param token      拉取 token
     */
    private void executeAsyncFetch(long generation, long token) {
        final com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc.DiscoveryServiceStub stub;
        synchronized (lock) {
            if (closed || generation != currentGeneration || token != fetchToken) {
                return;
            }
            stub = sessionManager.currentStub();
        }
        if (stub == null || !sessionManager.isReady()
                || sessionManager.currentGeneration() != generation) {
            finishFetchFailure(generation, token,
                    new RegistryException(ErrorCode.UNAVAILABLE, "session is not ready for snapshot fetch"));
            return;
        }
        FetchServiceSnapshotRequest request = FetchServiceSnapshotRequest.newBuilder()
                .setServiceKey(serviceKey)
                .setProtocolVersion(options.protocolVersion())
                .build();
        FetchObserver observer = new FetchObserver(generation, token);
        try {
            stub.withDeadlineAfter(options.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                    .fetchServiceSnapshot(request, observer);
        } catch (RuntimeException failure) {
            finishFetchFailure(generation, token, SdkErrors.fromThrowable(failure));
        }
    }

    /**
     * 异步拉取成功回调：仅当 token 与连接代次仍有效时清理状态并应用快照。
     *
     * @param generation 发起拉取时的连接代次
     * @param token      拉取 token
     * @param snapshot   完整视图快照
     */
    private void finishFetchSuccess(long generation, long token, ServiceViewSnapshot snapshot) {
        synchronized (lock) {
            if (closed || generation != currentGeneration || token != fetchToken) {
                return;
            }
            fetchInFlight = false;
            fetchAttempt = 0;
            cancelFuture(fetchRetryFuture);
            fetchRetryFuture = null;
        }
        applySnapshot(generation, snapshot);
    }

    /**
     * 异步拉取失败回调：清理在途标记并按指数退避安排下一次重试。
     *
     * <p>重试持续到成功或订阅关闭为止；退避封顶与 single-flight 保证即使服务端持续异常
     * 也不会形成拉取风暴。</p>
     *
     * @param generation 连接代次
     * @param token      拉取 token
     * @param failure    失败原因
     */
    private void finishFetchFailure(long generation, long token, Throwable failure) {
        synchronized (lock) {
            if (closed || generation != currentGeneration || token != fetchToken) {
                return;
            }
            fetchInFlight = false;
            RegistryException mapped = failure instanceof RegistryException
                    ? (RegistryException) failure : SdkErrors.fromThrowable(failure);
            LOGGER.warn("snapshot fetch failed for {}: {} ({})",
                    serviceKeyId, mapped.code(), mapped.getMessage());
            scheduleFetchRetryLocked(generation);
        }
    }

    /**
     * 安排异步快照拉取重试（持锁调用）。
     *
     * @param generation 连接代次
     */
    private void scheduleFetchRetryLocked(final long generation) {
        if (closed || generation != currentGeneration || fetchRetryFuture != null) {
            return;
        }
        if (!sessionManager.isReady() || sessionManager.currentGeneration() != generation) {
            return;
        }
        final int attempt = fetchAttempt++;
        long delayMs = fetchBackoff.delayForAttempt(attempt);
        try {
            fetchRetryFuture = scheduler.schedule(new Runnable() {
                @Override
                public void run() {
                    synchronized (lock) {
                        if (closed || generation != currentGeneration) {
                            fetchRetryFuture = null;
                            return;
                        }
                        fetchRetryFuture = null;
                    }
                    triggerSnapshotFetch(generation);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException rejected) {
            LOGGER.debug("skip snapshot fetch retry because scheduler is shutdown");
        }
    }

    /**
     * 为所有当前监听器投递一份快照通知（在单线程 callbackExecutor 中按入队顺序执行）。
     *
     * @param generation 快照所属连接代次
     * @param snapshot   快照
     */
    private void enqueueNotifications(final long generation, final ServiceViewSnapshot snapshot) {
        for (final ServiceViewListener listener : listeners) {
            enqueueForListener(generation, snapshot, listener);
        }
    }

    /** 为单个监听器投递通知任务；执行器已关闭时静默忽略。 */
    private void enqueueForListener(final long generation, final ServiceViewSnapshot snapshot,
                                    final ServiceViewListener listener) {
        try {
            callbackExecutor.execute(new Runnable() {
                @Override
                public void run() {
                    deliver(generation, snapshot, listener);
                }
            });
        } catch (RejectedExecutionException rejected) {
            LOGGER.debug("skip listener notification because callback executor is shutdown");
        }
    }

    /**
     * 在回调线程执行一次监听器通知。
     *
     * <p>局部流程：校验订阅仍开放且代次一致 -> 校验监听器仍绑定 -> 读取缓存确认该版本仍是最新
     * （若已有更新版本则跳过旧通知，避免乱序覆盖）-> 按监听器维度去重与单调性检查 ->
     * 记录已分发版本 -> 调用监听器（异常隔离）。</p>
     *
     * @param generation 通知所属代次
     * @param snapshot   待分发快照
     * @param listener   目标监听器
     */
    private void deliver(long generation, ServiceViewSnapshot snapshot, ServiceViewListener listener) {
        if (snapshot == null || snapshot.isStale()) {
            // 防御性保护：stale 磁盘兜底视图绝不进入在线监听器回调链路。
            return;
        }
        synchronized (lock) {
            if (closed || generation != currentGeneration) {
                return;
            }
        }
        if (!listeners.contains(listener)) {
            return;
        }
        ServiceViewSnapshot latest = cache.get(serviceKey);
        if (latest == null || latest.isStale() || latest.version().compareTo(snapshot.version()) != 0) {
            // 缓存被清空（连接切换）或已有更新/不一致视图：跳过本帧，更新视图由对应通知交付。
            return;
        }
        DeliveredState delivered = deliveredStates.get(listener);
        if (delivered != null && delivered.generation == generation
                && delivered.version.compareTo(snapshot.version()) >= 0) {
            // 同一连接内同一监听器不会重复收到相同或更旧版本。
            return;
        }
        deliveredStates.put(listener, new DeliveredState(generation, snapshot.version()));
        try {
            listener.onServiceView(snapshot);
        } catch (RuntimeException failure) {
            // 单个监听器异常不影响其它监听器与推送链路。
            LOGGER.warn("service view listener failed for {}: {}", serviceKeyId, failure.getMessage());
        }
    }

    /** 取消 gRPC 推送流调用；旧流已结束或取消失败时静默忽略。 */
    private static void cancelCall(ClientCallStreamObserver<SubscribeRequest> call, String reason) {
        if (call == null) {
            return;
        }
        try {
            call.cancel(reason, null);
        } catch (RuntimeException ignored) {
            // 流可能已由服务端/通道关闭，重复取消异常无业务意义。
        }
    }

    /** 取消定时任务；null 与已取消任务安全忽略。 */
    private static void cancelFuture(ScheduledFuture<?> future) {
        if (future != null) {
            future.cancel(false);
        }
    }

    /**
     * 订阅流响应观察者：实现 {@link ClientResponseObserver} 以捕获请求侧流引用用于取消，
     * 并把回调转交给 {@link #handlePush(long, long, ServicePush)} 与
     * {@link #handleStreamTerminated(long, long, Throwable)}。
     *
     * <p>注意：{@code Subscribe} 是服务端流，请求对象由 gRPC 自动发送，
     * {@code beforeStart} 中只保存/校验请求流引用，不能再次发送请求，否则会导致重复请求。</p>
     */
    private final class SubscribeObserver implements ClientResponseObserver<SubscribeRequest, ServicePush> {
        /** 所属连接代次。 */
        private final long generation;
        /** 流 token。 */
        private final long token;

        private SubscribeObserver(long generation, long token) {
            this.generation = generation;
            this.token = token;
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<SubscribeRequest> requestStream) {
            boolean stale;
            synchronized (lock) {
                stale = closed || generation != currentGeneration || token != streamToken;
                if (!stale) {
                    activeCall = requestStream;
                }
            }
            if (stale) {
                // 校验时流已失效（重连/关闭）：立即取消，避免服务端继续推送无效数据。
                try {
                    requestStream.cancel("stale subscription", null);
                } catch (RuntimeException ignored) {
                    // 流可能已取消。
                }
            }
        }

        @Override
        public void onNext(ServicePush push) {
            handlePush(generation, token, push);
        }

        @Override
        public void onError(Throwable failure) {
            handleStreamTerminated(generation, token, failure);
        }

        @Override
        public void onCompleted() {
            handleStreamTerminated(generation, token, null);
        }
    }

    /**
     * 异步完整快照拉取的收集观察者：把 {@link ServiceSnapshotChunk} 流交给独立分片重组器，
     * 校验服务键与版本一致性，集齐解析后回调订阅状态机。
     */
    private final class FetchObserver implements StreamObserver<ServiceSnapshotChunk> {
        /** 发起拉取时的连接代次。 */
        private final long generation;
        /** 拉取 token。 */
        private final long token;
        /** 本次拉取独占的分片重组器，避免与推送流的重组器相互干扰。 */
        private final ChunkAssembler localAssembler;
        /** 本次拉取第一片给出的版本与摘要（之后分片必须保持一致）。 */
        private boolean metaSet;
        private long apRev;
        private long cpRev;
        private String viewDigest = "";
        /** 本地完整性错误；非空时忽略后续分片，在终止回调中统一上报。 */
        private Throwable failure;
        /** 集齐并解析成功的快照。 */
        private ServiceViewSnapshot result;
        /** 是否已进入终止回调，保证成功/失败只上报一次。 */
        private boolean finished;

        private FetchObserver(long generation, long token) {
            this.generation = generation;
            this.token = token;
            this.localAssembler = new ChunkAssembler(options.maxSnapshotChunks());
        }

        @Override
        public void onNext(ServiceSnapshotChunk chunk) {
            Throwable localFailure = null;
            synchronized (this) {
                if (finished || failure != null) {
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
                    byte[] payload = localAssembler.addChunk(chunk.getSnapshotId(), chunk.getChunkIndex(),
                            chunk.getChunkCount(), chunk.getChecksum(), chunk.getPayload().toByteArray());
                    if (payload != null) {
                        ServiceView view = ServiceView.parseFrom(payload);
                        if (!SdkKeys.sameServiceKey(serviceKey, view.getServiceKey())) {
                            throw new SnapshotIntegrityException("snapshot payload service key mismatch");
                        }
                        result = new ServiceViewSnapshot(view, new ViewVersion(apRev, cpRev), viewDigest);
                    }
                } catch (SnapshotIntegrityException | InvalidProtocolBufferException invalid) {
                    // 记录首个完整性错误并释放分片；等待 onCompleted/onError 统一收敛。
                    localAssembler.reset();
                    failure = invalid;
                    localFailure = invalid;
                }
            }
            if (localFailure != null && LOGGER.isDebugEnabled()) {
                LOGGER.debug("async snapshot fetch chunk invalid for {}: {}",
                        serviceKeyId, localFailure.getMessage());
            }
        }

        @Override
        public void onError(Throwable streamFailure) {
            Throwable terminal;
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                terminal = failure != null ? failure : streamFailure;
                localAssembler.reset();
            }
            finishFetchFailure(generation, token, terminal);
        }

        @Override
        public void onCompleted() {
            ServiceViewSnapshot completed;
            Throwable terminal;
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                completed = result;
                terminal = failure;
                if (terminal == null && completed == null) {
                    terminal = new SnapshotIntegrityException("snapshot stream completed without complete payload");
                }
                localAssembler.reset();
            }
            if (terminal != null) {
                finishFetchFailure(generation, token, terminal);
            } else {
                finishFetchSuccess(generation, token, completed);
            }
        }
    }

    /** 监听器最近一次成功分发的代次与版本记录（只在单线程 callbackExecutor 中访问）。 */
    private static final class DeliveredState {
        /** 分发所属连接代次；连接切换后旧记录自动失效。 */
        final long generation;
        /** 已分发版本。 */
        final ViewVersion version;

        private DeliveredState(long generation, ViewVersion version) {
            this.generation = generation;
            this.version = version;
        }
    }
}
