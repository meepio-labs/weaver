package com.meepio.middleware.weaver.sdk.session;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.Close;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.CpWriteResponse;
import com.meepio.middleware.weaver.proto.Deregister;
import com.meepio.middleware.weaver.proto.DeregisterAck;
import com.meepio.middleware.weaver.proto.DiscoveryServiceGrpc;
import com.meepio.middleware.weaver.proto.ErrorFrame;
import com.meepio.middleware.weaver.proto.Heartbeat;
import com.meepio.middleware.weaver.proto.HeartbeatAck;
import com.meepio.middleware.weaver.proto.Hello;
import com.meepio.middleware.weaver.proto.HelloAck;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.Register;
import com.meepio.middleware.weaver.proto.RegisterAck;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.support.Backoff;
import com.meepio.middleware.weaver.sdk.support.SdkErrors;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * SDK 会话管理器：维护 {@code OpenSession} 双向流、Hello/Resume 握手、请求应答关联、
 * 周期心跳、断线指数退避重连与显式关闭。
 *
 * <p>核心职责与不变量：</p>
 * <ul>
 *   <li><strong>单连接模型</strong>：同一时刻最多持有一条活跃会话流，封装为不可变元数据 + 可变生命周期的
 *       {@link Connection}；所有请求经该连接的 requestId 映射等待应答；</li>
 *   <li><strong>连接代次 generation</strong>：每次尝试连接都会分配递增代次；断线与重连后旧代次回调一律失效，
 *       订阅流与异步快照拉取以此丢弃旧连接的迟到结果；</li>
 *   <li><strong>Resume 语义</strong>：重连时携带上一次保存的 {@code resumeSessionId/resumeToken}；
 *       服务端返回 {@code resumed=false} 表示新建会话（整体仍为 OK，禁止把 resume 失败映射为
 *       SESSION_NOT_FOUND），SDK 统一更新新 sessionId 与新 resumeToken；</li>
 *   <li><strong>心跳纯续租</strong>：按 HelloAck 返回的 {@code heartbeat_interval_ms} 周期批量发送心跳；
 *       空实例列表也发送以维持会话存活；心跳失败视为连接故障并触发重连；</li>
 *   <li><strong>重连策略</strong>：断线后按 {@link Backoff} 指数退避 + 抖动异步重连，每轮连接按 endpoints
 *       轮询顺序依次尝试，全部失败再进入下一轮退避；重连过程中不与本地业务调用阻塞耦合；</li>
 *   <li><strong>显式关闭</strong>：{@link #close()} 发送 {@code Close} 帧并结束请求流，服务端按 CLIENT_CLOSE
 *       立即删除临时实例（不进入宽限期）；关闭后不再重连。</li>
 * </ul>
 *
 * <p>线程安全：状态迁移（安装连接、断开清理、重连调度、关闭）统一在 {@code lifecycleLock} 内完成；
 * 发送帧由 {@code sendLock} 串行化（gRPC {@code StreamObserver} 不允许并发调用）；等待应答不持锁，
 * 因此心跳、注册与重连可以并发推进而不会互相阻塞。</p>
 */
public final class SessionManager {
    /** 兜底心跳周期：仅当服务端 HelloAck 未返回合法正数时使用。 */
    private static final long FALLBACK_HEARTBEAT_INTERVAL_MS = 5_000L;
    /** 兜底单批注册上限：仅当服务端未返回合法正数时使用。 */
    private static final int FALLBACK_MAX_REGISTER_BATCH = 1_000;
    /** 显式关闭时等待通道优雅终止的最长时间，兼顾 Close 帧送达与关闭耗时。 */
    private static final long CLOSE_AWAIT_MS = 500L;
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionManager.class);

    /** SDK 启动选项（endpoints、协议版本、超时与重连退避等）。 */
    private final SdkOptions options;
    /** 通道工厂：每次连接尝试创建一个新通道。 */
    private final ChannelFactory channelFactory;
    /** 定时调度器：心跳、重连与订阅重试任务共用（由 ClientRuntime 创建并负责关闭）。 */
    private final ScheduledExecutorService scheduler;
    /** 工作线程池：执行阻塞的端点连接尝试，避免占用定时线程或 gRPC 回调线程。 */
    private final ExecutorService worker;
    /** 会话事件监听器（注册管理器、订阅管理器）。 */
    private final CopyOnWriteArrayList<SessionListener> listeners =
            new CopyOnWriteArrayList<SessionListener>();
    /** 在途请求表：requestId -> 等待中的 ServerFrame 应答。 */
    private final ConcurrentHashMap<String, CompletableFuture<ServerFrame>> pendingRequests =
            new ConcurrentHashMap<String, CompletableFuture<ServerFrame>>();
    /** 请求编号序列：单调递增，保证同一会话内 requestId 不复用。 */
    private final AtomicLong requestSequence = new AtomicLong(0L);
    /** 连接代次序列：每次连接尝试分配一个递增代次。 */
    private final AtomicLong generationSequence = new AtomicLong(0L);
    /** 当前活跃连接；断线或关闭时为 null。 */
    private final AtomicReference<Connection> current = new AtomicReference<Connection>();
    /** gRPC 请求流发送锁：保证同一 StreamObserver 不会被多个线程并发 onNext。 */
    private final Object sendLock = new Object();
    /** 生命周期锁：保护连接安装/断开/重连调度/关闭状态迁移。 */
    private final Object lifecycleLock = new Object();
    /** 重连退避策略。 */
    private final Backoff reconnectBackoff;
    /** 是否已启动（幂等保护）。 */
    private final AtomicLong startedFlag = new AtomicLong(0L);
    /** 是否已关闭（关闭后不再重连、不再接受新请求）。 */
    private volatile boolean closed = false;
    /** 上一轮成功会话 ID，用于断线重连 Resume。 */
    private volatile String resumeSessionId;
    /** 上一轮 resumeToken，服务端每次 resume 成功后轮换。 */
    private volatile String resumeToken;
    /** 下一次连接尝试的起始 endpoint 下标（轮询故障切换）。 */
    private int endpointCursor = 0;
    /** 当前重连退避尝试次数（连接成功后清零），由 lifecycleLock 保护。 */
    private int reconnectAttempt = 0;
    /** 已排期的重连任务；null 表示没有待执行重连，由 lifecycleLock 保护。 */
    private ScheduledFuture<?> reconnectFuture;

    /**
     * 构造会话管理器（由 {@code ClientRuntime} 统一装配）。
     *
     * @param options       SDK 选项，不能为空
     * @param channelFactory 通道工厂，不能为空
     * @param scheduler     定时调度器，不能为空
     * @param worker        工作线程池，不能为空
     */
    public SessionManager(SdkOptions options, ChannelFactory channelFactory, ScheduledExecutorService scheduler,
                          ExecutorService worker) {
        this.options = Objects.requireNonNull(options, "options");
        this.channelFactory = Objects.requireNonNull(channelFactory, "channelFactory");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.worker = Objects.requireNonNull(worker, "worker");
        this.reconnectBackoff = new Backoff(options.reconnectInitialDelayMs(), options.reconnectMaxDelayMs());
    }

    /**
     * 注册会话事件监听器。
     *
     * @param listener 监听器，不能为空
     */
    public void addListener(SessionListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        listeners.addIfAbsent(listener);
    }

    /**
     * 移除会话事件监听器。
     *
     * @param listener 监听器，可为 null
     */
    public void removeListener(SessionListener listener) {
        if (listener != null) {
            listeners.remove(listener);
        }
    }

    /**
     * 启动会话：同步轮询全部 endpoints 建立首条会话并完成 Hello 握手。
     *
     * <p>幂等：已启动再次调用直接返回；关闭后再启动抛出 {@link IllegalStateException}。
     * 所有端点均连接失败时抛出 {@link ErrorCode#UNAVAILABLE} 异常，不自动后台重试（由业务决定是否重启客户端）。</p>
     *
     * @throws RegistryException 所有端点连接/握手失败时
     */
    public void start() {
        synchronized (lifecycleLock) {
            if (closed) {
                throw new IllegalStateException("session manager is closed");
            }
            if (startedFlag.get() == 1L) {
                return;
            }
            startedFlag.set(1L);
        }
        try {
            // 首次连接在调用线程同步完成，便于业务在 start() 返回后立即注册实例。
            connectWithFailover(true);
        } catch (RuntimeException e) {
            synchronized (lifecycleLock) {
                startedFlag.set(0L);
            }
            throw e;
        }
    }

    /** @return 当前是否已建立可用会话连接 */
    public boolean isReady() {
        Connection conn = current.get();
        return conn != null && !conn.down && !closed;
    }

    /** @return 当前会话 ID；未连接或已关闭时返回 null */
    public String sessionId() {
        Connection conn = current.get();
        return conn == null ? null : conn.sessionId();
    }

    /** @return 当前连接代次；未连接时返回 0 */
    public long currentGeneration() {
        Connection conn = current.get();
        return conn == null ? 0L : conn.generation;
    }

    /**
     * 获取当前连接上的 DiscoveryService 异步 stub，供订阅流与快照拉取使用。
     *
     * @return 当前 stub；未连接时返回 null
     */
    public DiscoveryServiceGrpc.DiscoveryServiceStub currentStub() {
        Connection conn = current.get();
        return conn == null || conn.down ? null : conn.stub;
    }

    /**
     * 在当前会话连接上执行一次 CP 控制面一元写（{@code DiscoveryService.CpWrite}）。
     *
     * <p>设计说明：复用 OpenSession 当前连接对应的 gRPC 通道，避免为 CP 写单独维护通道与端点轮询；
     * 请求超时使用 {@link SdkOptions#rpcTimeoutMs()}，连接断开/未就绪与网络异常统一经
     * {@link SdkErrors} 转换为携带权威错误码的 {@code RegistryException}。本方法为阻塞调用，
     * 禁止在 gRPC 回调线程中调用。</p>
     *
     * @param request CP 写请求，不能为空
     * @return 服务端原始 CP 写响应（业务错误码由调用方检查）
     * @throws IllegalArgumentException 请求为空时
     * @throws RegistryException        未连接、超时或传输失败时
     */
    public CpWriteResponse cpWrite(CpWriteRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        Connection conn = requireConnection();
        DiscoveryServiceGrpc.DiscoveryServiceBlockingStub stub = DiscoveryServiceGrpc
                .newBlockingStub(conn.channel)
                .withDeadlineAfter(options.rpcTimeoutMs(), TimeUnit.MILLISECONDS);
        try {
            return stub.cpWrite(request);
        } catch (RuntimeException e) {
            throw SdkErrors.fromThrowable(e);
        }
    }

    /**
     * 当前会话允许的单次注册批大小（来自服务端 HelloAck）。
     *
     * @return 正数；未连接或服务端未返回时退回兜底值
     */
    public int maxRegisterBatch() {
        Connection conn = current.get();
        if (conn == null) {
            return FALLBACK_MAX_REGISTER_BATCH;
        }
        int max = conn.maxRegisterBatch();
        return max > 0 ? max : FALLBACK_MAX_REGISTER_BATCH;
    }

    /**
     * 发送批量注册请求并等待 RegisterAck，返回逐实例回执。
     *
     * <p>注意：调用方（注册管理器）负责分批与跟踪；本方法在等待应答时会阻塞当前线程，
     * 禁止在 gRPC 回调线程直接调用。</p>
     *
     * @param instances 注册请求列表（非空由调用方校验）
     * @return 逐实例回执（顺序与请求一致）
     * @throws RegistryException 未连接、超时、服务端错误或连接中断时
     */
    public List<InstanceAck> register(List<InstanceRegistration> instances) {
        Connection conn = requireConnection();
        String requestId = nextRequestId("reg");
        Register request = Register.newBuilder()
                .setRequestId(requestId)
                .addAllInstances(instances)
                .build();
        ServerFrame response = exchange(conn, requestId,
                ClientFrame.newBuilder().setRegisterReq(request).build());
        if (response.getPayloadCase() != ServerFrame.PayloadCase.REGISTER_ACK) {
            throw new RegistryException(ErrorCode.INTERNAL,
                    "unexpected response for register: " + response.getPayloadCase());
        }
        RegisterAck ack = response.getRegisterAck();
        return ack.getResultsList();
    }

    /**
     * 发送批量注销请求并等待 DeregisterAck，返回逐实例回执。
     *
     * @param keys 实例键列表（非空由调用方校验）
     * @return 逐实例回执（顺序与请求一致）
     * @throws RegistryException 未连接、超时、服务端错误或连接中断时
     */
    public List<InstanceAck> deregister(List<InstanceKey> keys) {
        Connection conn = requireConnection();
        String requestId = nextRequestId("dereg");
        Deregister request = Deregister.newBuilder()
                .setRequestId(requestId)
                .addAllInstanceKeys(keys)
                .build();
        ServerFrame response = exchange(conn, requestId,
                ClientFrame.newBuilder().setDeregisterReq(request).build());
        if (response.getPayloadCase() != ServerFrame.PayloadCase.DEREGISTER_ACK) {
            throw new RegistryException(ErrorCode.INTERNAL,
                    "unexpected response for deregister: " + response.getPayloadCase());
        }
        DeregisterAck ack = response.getDeregisterAck();
        return ack.getResultsList();
    }

    /**
     * 显式关闭会话：发送 Close 帧（服务端按 CLIENT_CLOSE 立即删除临时实例，不进入宽限期），
     * 结束请求流并优雅关闭通道。幂等；关闭后不再重连。
     */
    public void close() {
        final Connection conn;
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
            if (reconnectFuture != null) {
                reconnectFuture.cancel(false);
                reconnectFuture = null;
            }
            conn = current.getAndSet(null);
            if (conn != null) {
                // 标记 down 并取消心跳：之后迟到的流回调与心跳任务都会直接返回。
                conn.markDown();
                cancelHeartbeat(conn);
            }
        }
        // 所有在途请求立即失败，避免业务线程被挂起到超时。
        failAllPending(new RegistryException(ErrorCode.UNAVAILABLE, "client closed"));
        resumeSessionId = null;
        resumeToken = null;
        if (conn != null) {
            // 先发送 Close 帧再 onCompleted，保证服务端能区分“显式关闭”与“普通断流”。
            try {
                synchronized (sendLock) {
                    conn.requestObserver.onNext(
                            ClientFrame.newBuilder().setClose(Close.getDefaultInstance()).build());
                }
            } catch (RuntimeException e) {
                LOGGER.debug("failed to send Close frame: {}", e.getMessage());
            }
            try {
                synchronized (sendLock) {
                    conn.requestObserver.onCompleted();
                }
            } catch (RuntimeException e) {
                LOGGER.debug("failed to complete session request stream: {}", e.getMessage());
            }
            shutdownChannelGracefully(conn.channel);
            notifyListenersLost(conn.generation, null);
        }
    }

    /** 令牌/是否关闭校验后返回当前连接，未连接统一抛 UNAVAILABLE。 */
    private Connection requireConnection() {
        Connection conn = current.get();
        if (closed || conn == null || conn.down) {
            throw new RegistryException(ErrorCode.UNAVAILABLE, "session is not connected");
        }
        return conn;
    }

    /** 生成唯一请求 ID。 */
    private String nextRequestId(String prefix) {
        return prefix + "-" + requestSequence.incrementAndGet();
    }

    /**
     * 按轮询顺序尝试全部 endpoint，直到有一条连接安装成功。
     *
     * @param initial 是否为启动首次连接（决定重连成功后是否立即补发心跳）
     * @return 已安装成功的连接
     * @throws RegistryException 所有端点均失败时抛出最后一个错误
     */
    private Connection connectWithFailover(boolean initial) {
        List<String> endpoints = options.endpoints();
        int size = endpoints.size();
        int startIndex;
        synchronized (lifecycleLock) {
            startIndex = endpointCursor % size;
            // 每轮从下一个起点开始，实现跨节点轮询故障切换。
            endpointCursor = (startIndex + 1) % size;
        }
        RegistryException lastFailure = null;
        for (int i = 0; i < size; i++) {
            if (closed) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "session manager is closed");
            }
            String endpoint = endpoints.get((startIndex + i) % size);
            long generation = generationSequence.incrementAndGet();
            Connection conn = null;
            try {
                conn = openConnection(endpoint, generation);
                installConnection(conn, initial);
                return conn;
            } catch (RuntimeException failure) {
                lastFailure = toRegistryException(failure);
                LOGGER.warn("connect to {} failed: {}", endpoint, lastFailure.getMessage());
                if (conn != null) {
                    shutdownChannelGracefully(conn.channel);
                }
            }
        }
        if (lastFailure != null) {
            throw lastFailure;
        }
        throw new RegistryException(ErrorCode.UNAVAILABLE, "all endpoints failed");
    }

    /**
     * 在单个 endpoint 上创建通道、打开会话流并完成 Hello 握手。
     *
     * @param endpoint   接入节点地址
     * @param generation 本次连接尝试分配的代次
     * @return 已完成 Hello 握手但尚未安装为 current 的连接
     */
    private Connection openConnection(final String endpoint, final long generation) {
        ManagedChannel channel = null;
        try {
            channel = channelFactory.create(endpoint);
            final CompletableFuture<HelloAck> helloFuture = new CompletableFuture<HelloAck>();
            final AtomicReference<Connection> connectionRef = new AtomicReference<Connection>();
            DiscoveryServiceGrpc.DiscoveryServiceStub stub = DiscoveryServiceGrpc.newStub(channel);
            StreamObserver<ClientFrame> requestObserver = stub.openSession(new StreamObserver<ServerFrame>() {
                @Override
                public void onNext(ServerFrame frame) {
                    handleServerFrame(frame, helloFuture);
                }

                @Override
                public void onError(Throwable t) {
                    RegistryException failure = SdkErrors.fromThrowable(t);
                    helloFuture.completeExceptionally(failure);
                    Connection conn = connectionRef.get();
                    if (conn != null) {
                        handleConnectionDown(conn, failure);
                    }
                }

                @Override
                public void onCompleted() {
                    RegistryException failure = new RegistryException(ErrorCode.UNAVAILABLE,
                            "session stream closed by server");
                    helloFuture.completeExceptionally(failure);
                    Connection conn = connectionRef.get();
                    if (conn != null) {
                        handleConnectionDown(conn, failure);
                    }
                }
            });
            Connection connection = new Connection(generation, channel, requestObserver, stub);
            connectionRef.set(connection);
            Hello.Builder hello = Hello.newBuilder()
                    .setProtocolVersion(options.protocolVersion())
                    .setClientId(options.clientId())
                    .addAllCapabilities(options.capabilities());
            // 断线重连：携带上一次会话 ID 与 token 尝试恢复；首次连接两者为空。
            String resumeId = resumeSessionId;
            String token = resumeToken;
            if (resumeId != null && !resumeId.isEmpty() && token != null && !token.isEmpty()) {
                hello.setResumeSessionId(resumeId).setResumeToken(token);
            }
            try {
                synchronized (sendLock) {
                    requestObserver.onNext(ClientFrame.newBuilder().setHello(hello.build()).build());
                }
            } catch (RuntimeException sendFailure) {
                RegistryException failure = toRegistryException(sendFailure);
                helloFuture.completeExceptionally(failure);
                throw failure;
            }
            HelloAck ack;
            try {
                ack = helloFuture.get(options.rpcTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new RegistryException(ErrorCode.TIMEOUT,
                        "hello timeout after " + options.rpcTimeoutMs() + "ms");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RegistryException(ErrorCode.UNAVAILABLE, "hello interrupted");
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                throw toRegistryException(cause == null ? e : cause);
            }
            if (ack.getCode() != com.meepio.middleware.weaver.proto.ErrorCode.OK
                    && ack.getCode() != com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED) {
                throw SdkErrors.fromProto(ack.getCode(), ack.getMessage());
            }
            connection.bindHelloAck(ack);
            // 记录最新的会话凭据：resume 成功时 token 已轮换，resume 失败时为新会话凭据。
            resumeSessionId = ack.getSessionId();
            resumeToken = ack.getResumeToken();
            return connection;
        } catch (RuntimeException e) {
            // 任意握手失败都必须关闭已创建的通道，避免泄漏线程与连接。
            if (channel != null) {
                channel.shutdownNow();
            }
            throw e;
        }
    }

    /**
     * 把连接安装为 current 并启动心跳任务。
     *
     * <p>安装前二次检查关闭状态与连接是否已在握手期间断开；重连成功的连接会以 0 初始延迟
     * 立即发送一次心跳，用于发现旧会话中已丢失的实例并触发重新注册。</p>
     */
    private void installConnection(final Connection conn, boolean initial) {
        synchronized (lifecycleLock) {
            if (closed) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "session manager is closed");
            }
            if (conn.down) {
                throw new RegistryException(ErrorCode.UNAVAILABLE, "connection closed during handshake");
            }
            current.set(conn);
            reconnectAttempt = 0;
            scheduleHeartbeatLocked(conn, initial);
        }
        notifyListenersEstablished(conn, initial);
    }

    /** 在生命周期锁内安排当前连接的周期心跳；必须保证同一连接只有一个心跳任务。 */
    private void scheduleHeartbeatLocked(final Connection conn, boolean initial) {
        long interval = conn.heartbeatIntervalMs();
        if (interval <= 0L) {
            interval = FALLBACK_HEARTBEAT_INTERVAL_MS;
        }
        // 首次连接等一个周期再发；重连成功立即补发一次心跳，尽快发现并补注册缺失实例。
        long initialDelay = initial ? interval : 0L;
        ScheduledFuture<?> future = scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                runHeartbeat(conn);
            }
        }, initialDelay, interval, TimeUnit.MILLISECONDS);
        conn.heartbeatFuture = future;
    }

    /** 取消连接的心跳任务（若存在）。 */
    private void cancelHeartbeat(Connection conn) {
        ScheduledFuture<?> future = conn.heartbeatFuture;
        if (future != null) {
            future.cancel(false);
            conn.heartbeatFuture = null;
        }
    }

    /**
     * 执行一次批量心跳：收集监听器跟踪的实例键 -> 发送 Heartbeat -> 通知缺失实例。
     *
     * <p>心跳为纯续租，不产生任何变更事件；即使没有实例也发送空列表以刷新会话租约。
     * 心跳失败意味着会话可能已过期或连接断开，直接走连接断开处理并触发重连。</p>
     */
    private void runHeartbeat(Connection conn) {
        if (closed || current.get() != conn || conn.down) {
            return;
        }
        try {
            List<InstanceKey> keys = collectTrackedInstanceKeys();
            String requestId = nextRequestId("hb");
            Heartbeat request = Heartbeat.newBuilder()
                    .setRequestId(requestId)
                    .addAllInstanceKeys(keys)
                    .build();
            ServerFrame response = exchange(conn, requestId,
                    ClientFrame.newBuilder().setHeartbeatReq(request).build());
            if (response.getPayloadCase() != ServerFrame.PayloadCase.HEARTBEAT_ACK) {
                throw new RegistryException(ErrorCode.INTERNAL,
                        "unexpected response for heartbeat: " + response.getPayloadCase());
            }
            HeartbeatAck ack = response.getHeartbeatAck();
            if (ack.getMissingInstanceKeysCount() > 0) {
                List<InstanceKey> missing = Collections.unmodifiableList(
                        new ArrayList<InstanceKey>(ack.getMissingInstanceKeysList()));
                notifyMissingInstances(missing);
            }
        } catch (RuntimeException failure) {
            if (!closed && current.get() == conn) {
                LOGGER.info("heartbeat failed, trigger reconnect: {}", failure.getMessage());
                handleConnectionDown(conn, toRegistryException(failure));
            }
        }
    }

    /** 聚合所有监听器当前跟踪的实例键并按内部键去重。 */
    private List<InstanceKey> collectTrackedInstanceKeys() {
        Map<String, InstanceKey> deduped = new LinkedHashMap<String, InstanceKey>();
        for (SessionListener listener : listeners) {
            List<InstanceKey> keys;
            try {
                keys = listener.trackedInstanceKeys();
            } catch (RuntimeException e) {
                LOGGER.warn("trackedInstanceKeys failed: {}", e.getMessage());
                continue;
            }
            if (keys == null) {
                continue;
            }
            for (InstanceKey key : keys) {
                if (key == null) {
                    continue;
                }
                try {
                    deduped.put(SdkKeys.instanceKeyId(key), key);
                } catch (IllegalArgumentException invalid) {
                    LOGGER.warn("skip invalid instance key in heartbeat: {}", invalid.getMessage());
                }
            }
        }
        return new ArrayList<InstanceKey>(deduped.values());
    }

    /**
     * 发送请求帧并阻塞等待对应应答。
     *
     * <p>流程：登记在途 future -> 校验连接仍为当前连接 -> 加发送锁 onNext -> 等待应答或超时。</p>
     */
    private ServerFrame exchange(Connection conn, String requestId, ClientFrame frame) {
        CompletableFuture<ServerFrame> future = new CompletableFuture<ServerFrame>();
        pendingRequests.put(requestId, future);
        if (closed || current.get() != conn || conn.down) {
            pendingRequests.remove(requestId);
            throw new RegistryException(ErrorCode.UNAVAILABLE, "session is not connected");
        }
        try {
            synchronized (sendLock) {
                conn.requestObserver.onNext(frame);
            }
        } catch (RuntimeException sendFailure) {
            pendingRequests.remove(requestId);
            RegistryException failure = toRegistryException(sendFailure);
            handleConnectionDown(conn, failure);
            throw failure;
        }
        try {
            return future.get(options.rpcTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pendingRequests.remove(requestId);
            throw new RegistryException(ErrorCode.TIMEOUT,
                    "request " + requestId + " timeout after " + options.rpcTimeoutMs() + "ms");
        } catch (InterruptedException e) {
            pendingRequests.remove(requestId);
            Thread.currentThread().interrupt();
            throw new RegistryException(ErrorCode.UNAVAILABLE, "request interrupted");
        } catch (ExecutionException e) {
            pendingRequests.remove(requestId);
            Throwable cause = e.getCause();
            throw toRegistryException(cause == null ? e : cause);
        }
    }

    /**
     * 处理服务端入站帧：HelloAck 完成握手；带 requestId 的应答完成对应请求；
     * ErrorFrame 无 requestId，失败握手（若未完成）与全部在途请求。
     */
    private void handleServerFrame(ServerFrame frame, CompletableFuture<HelloAck> helloFuture) {
        if (frame == null) {
            return;
        }
        switch (frame.getPayloadCase()) {
            case HELLO_ACK: {
                HelloAck ack = frame.getHelloAck();
                if (ack.getCode() != com.meepio.middleware.weaver.proto.ErrorCode.OK
                        && ack.getCode() != com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED) {
                    helloFuture.completeExceptionally(SdkErrors.fromProto(ack.getCode(), ack.getMessage()));
                } else {
                    helloFuture.complete(ack);
                }
                break;
            }
            case REGISTER_ACK:
                completePending(frame.getRegisterAck().getRequestId(), frame);
                break;
            case DEREGISTER_ACK:
                completePending(frame.getDeregisterAck().getRequestId(), frame);
                break;
            case HEARTBEAT_ACK:
                completePending(frame.getHeartbeatAck().getRequestId(), frame);
                break;
            case ERROR: {
                ErrorFrame error = frame.getError();
                RegistryException failure = SdkErrors.fromProto(error.getCode(), error.getMessage());
                helloFuture.completeExceptionally(failure);
                failAllPending(failure);
                break;
            }
            default:
                LOGGER.warn("ignore unexpected server frame: {}", frame.getPayloadCase());
                break;
        }
    }

    /** 按 requestId 完成等待中的请求；找不到则忽略（可能已超时或连接已清理）。 */
    private void completePending(String requestId, ServerFrame frame) {
        if (requestId == null) {
            return;
        }
        CompletableFuture<ServerFrame> future = pendingRequests.remove(requestId);
        if (future != null) {
            future.complete(frame);
        }
    }

    /** 以给定异常失败全部在途请求并清空表。 */
    private void failAllPending(RegistryException failure) {
        for (String requestId : pendingRequests.keySet()) {
            CompletableFuture<ServerFrame> future = pendingRequests.remove(requestId);
            if (future != null) {
                future.completeExceptionally(failure);
            }
        }
    }

    /**
     * 连接断开统一处理：仅当断开的是当前连接时生效；标记 down、移除 current、取消心跳、
     * 失败在途请求、通知监听器并按退避安排重连。
     */
    private void handleConnectionDown(Connection conn, RegistryException cause) {
        conn.markDown();
        boolean wasCurrent;
        synchronized (lifecycleLock) {
            wasCurrent = current.compareAndSet(conn, null);
            if (!wasCurrent) {
                return;
            }
            cancelHeartbeat(conn);
            if (!closed) {
                scheduleReconnectLocked();
            }
        }
        failAllPending(cause);
        notifyListenersLost(conn.generation, cause);
        // 旧通道异步关闭，避免在 gRPC 回调线程内阻塞等待shutdown。
        shutdownChannelAsync(conn.channel);
    }

    /** 在生命周期锁内安排下一次重连（已有排期时不重复安排）。 */
    private void scheduleReconnectLocked() {
        if (closed || reconnectFuture != null) {
            return;
        }
        int attempt = reconnectAttempt++;
        long delayMs = reconnectBackoff.delayForAttempt(attempt);
        reconnectFuture = scheduler.schedule(new Runnable() {
            @Override
            public void run() {
                synchronized (lifecycleLock) {
                    reconnectFuture = null;
                }
                startReconnectAttempt();
            }
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    /** 在 worker 线程执行一次重连（迭代全部 endpoints）；失败则按退避安排下一轮。 */
    private void startReconnectAttempt() {
        if (closed || current.get() != null) {
            return;
        }
        try {
            worker.execute(new Runnable() {
                @Override
                public void run() {
                    if (closed || current.get() != null) {
                        return;
                    }
                    try {
                        connectWithFailover(false);
                    } catch (RuntimeException failure) {
                        if (!closed) {
                            LOGGER.info("reconnect attempt failed: {}", failure.getMessage());
                            synchronized (lifecycleLock) {
                                scheduleReconnectLocked();
                            }
                        }
                    }
                }
            });
        } catch (RejectedExecutionException rejected) {
            // 客户端正在关闭：不再安排重连。
            LOGGER.debug("skip reconnect because worker is shutdown");
        }
    }

    /** 通知所有监听器会话已建立；单个监听器异常不影响其它监听器。 */
    private void notifyListenersEstablished(Connection conn, boolean initial) {
        for (SessionListener listener : listeners) {
            try {
                listener.onSessionEstablished(conn.generation, conn.helloAck.getResumed(), initial);
            } catch (RuntimeException e) {
                LOGGER.warn("session established listener failed: {}", e.getMessage());
            }
        }
    }

    /** 通知所有监听器会话已断开（连接被移除或关闭后调用）。 */
    private void notifyListenersLost(long generation, Throwable cause) {
        for (SessionListener listener : listeners) {
            try {
                listener.onSessionLost(generation, cause);
            } catch (RuntimeException e) {
                LOGGER.warn("session lost listener failed: {}", e.getMessage());
            }
        }
    }

    /** 通知所有监听器心跳缺失实例；单个监听器异常不影响其它监听器。 */
    private void notifyMissingInstances(List<InstanceKey> missing) {
        for (SessionListener listener : listeners) {
            try {
                listener.onMissingInstances(missing);
            } catch (RuntimeException e) {
                LOGGER.warn("missing instance listener failed: {}", e.getMessage());
            }
        }
    }

    /** 把任意异常归一化为权威 RegistryException。 */
    private static RegistryException toRegistryException(Throwable throwable) {
        if (throwable instanceof RegistryException) {
            return (RegistryException) throwable;
        }
        return SdkErrors.fromThrowable(throwable);
    }

    /** 异步关闭通道：通过 worker 执行优雅关闭，避免占用调用线程或 gRPC 回调线程。 */
    private void shutdownChannelAsync(final ManagedChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            worker.execute(new Runnable() {
                @Override
                public void run() {
                    shutdownChannelGracefully(channel);
                }
            });
        } catch (RejectedExecutionException rejected) {
            channel.shutdownNow();
        }
    }

    /** 优雅关闭通道：先 shutdown 允许在途帧刷出，超时后 shutdownNow 强制释放。 */
    private static void shutdownChannelGracefully(ManagedChannel channel) {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(CLOSE_AWAIT_MS, TimeUnit.MILLISECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 单次连接尝试的不可变身份 + 可变生命周期状态。
     *
     * <p>generation 在尝试创建时分配并单调递增；只有 Hello 握手成功后才绑定 {@code helloAck}
     * 并安装为 current。{@code down} 一旦置 true 不可恢复，用于阻止迟到回调继续发送。</p>
     */
    private static final class Connection {
        /** 连接代次，用于丢弃旧连接回调与异步结果。 */
        final long generation;
        /** 该连接独占的 gRPC 通道。 */
        final ManagedChannel channel;
        /** OpenSession 请求流观察者。 */
        final StreamObserver<ClientFrame> requestObserver;
        /** 基于该通道的 DiscoveryService 异步 stub。 */
        final DiscoveryServiceGrpc.DiscoveryServiceStub stub;
        /** HelloAck 握手结果；握手完成前为 null。 */
        volatile HelloAck helloAck;
        /** 周期心跳任务句柄；由 SessionManager 在生命周期锁/断开流程中读写。 */
        volatile ScheduledFuture<?> heartbeatFuture;
        /** 连接是否已失效（断线/关闭）。 */
        volatile boolean down;

        Connection(long generation, ManagedChannel channel, StreamObserver<ClientFrame> requestObserver,
                   DiscoveryServiceGrpc.DiscoveryServiceStub stub) {
            this.generation = generation;
            this.channel = channel;
            this.requestObserver = requestObserver;
            this.stub = stub;
        }

        /** 绑定 HelloAck 结果（只在握手成功时调用一次）。 */
        void bindHelloAck(HelloAck ack) {
            this.helloAck = ack;
        }

        /** 标记连接已失效；幂等。 */
        void markDown() {
            this.down = true;
        }

        /** @return 当前会话 ID；未握手时返回 null */
        String sessionId() {
            HelloAck ack = helloAck;
            return ack == null ? null : ack.getSessionId();
        }

        /** @return 服务端下发的心跳周期（毫秒）；未握手或非正数时返回 0 */
        long heartbeatIntervalMs() {
            HelloAck ack = helloAck;
            return ack == null ? 0L : ack.getHeartbeatIntervalMs();
        }

        /** @return 服务端下发的单批注册上限；未握手或非正数时返回 0 */
        int maxRegisterBatch() {
            HelloAck ack = helloAck;
            return ack == null ? 0 : ack.getMaxRegisterBatch();
        }
    }
}
