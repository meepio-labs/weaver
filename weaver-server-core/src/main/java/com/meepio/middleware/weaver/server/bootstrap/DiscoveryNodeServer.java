package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.foundation.time.TickSource;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.health.HealthPort;
import com.meepio.middleware.weaver.server.admin.http.AdminHttpServer;
import com.meepio.middleware.weaver.server.cluster.ClusterRuntime;
import com.meepio.middleware.weaver.server.cp.CpRuntime;
import com.meepio.middleware.weaver.server.grpc.service.DiscoveryServiceImpl;
import com.meepio.middleware.weaver.server.grpc.policy.DataPlanePolicyGuard;
import com.meepio.middleware.weaver.server.probe.DefaultProbeTransport;
import com.meepio.middleware.weaver.server.probe.GlobalProbePolicy;
import com.meepio.middleware.weaver.server.probe.ProbeScheduler;
import com.meepio.middleware.weaver.server.schedule.MaintenanceScheduler;
import com.meepio.middleware.weaver.server.wiring.AdminPortsFactory;
import com.meepio.middleware.weaver.server.wiring.AdminHealthAdapter;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Discovery Node 组合根：装配 AP 引擎、推送分发、gRPC 接入与后台维护调度，并管理进程生命周期。
 *
 * <p>组件依赖关系（全部由本类单点装配，避免业务类互相 new 破坏依赖方向）：</p>
 * <pre>
 * ApEngine ──监听──► PushDispatcher ──扇出──► SubscriptionRegistry ──► PushStreamSession
 *    ▲                    ▲                                              ▲
 *    │                    │                                              │
 *    └──── SessionFrameHandler / DiscoveryServiceImpl ─── gRPC Server ───┘
 *    ▲
 *    └── MaintenanceScheduler（宽限期 / TTL 周期清理）
 * </pre>
 *
 * <p>集群模式（{@code options.seeds()} 非空）额外装配 {@link ClusterRuntime}：注册
 * {@code ClusterService} gRPC 服务，并在 gRPC 绑定成功后回填真实监听端口、启动 SWIM 探测与
 * AP 变更同步调度；种子为空时保持纯单节点行为，不创建集群线程与集群服务。</p>
 *
 * <p>CP 模式（{@code options.cpEnabled()} 为 true）额外装配 {@link CpRuntime}：启动 JRaft CP 节点，
 * 把其投影缓存注入 {@link PushDispatcher} 以输出 AP+CP 合并视图，并把 CP 控制服务注入
 * {@code DiscoveryServiceImpl} 以开放 {@code CpWrite/CpRead/ListServices} 控制面 RPC；
 * CP 未启用时相关 RPC 返回 {@code UNIMPLEMENTED}。</p>
 *
 * <p>管理 HTTP 模式（{@code options.adminEnabled()} 为 true）额外装配独立的管理 HTTP 适配层：
 * 使用 {@link AdminPortsFactory} 把 AP/CP/推送/集群运行时投影为只读管理端口，监听
 * {@code options.adminHost():options.adminPort()}（默认仅本机回环，端口 0 由内核分配）。
 * 管理 HTTP 拥有独立线程池与限流，与 gRPC 数据面互不阻塞；未开启时完全不创建管理线程与端口。</p>
 *
 * <p>主动健康探测模式（{@code config.probeEnabled()} 为 true）额外装配 {@link ProbeScheduler}：
 * 按 rendezvous hash 指派负责探测节点，使用独立探测线程池执行 TCP/HTTP 探测，通过阈值防抖后写入
 * AP 健康 overlay；探测结果不写 CP、不进 Raft，探测失败只改变健康状态不删除实例。</p>
 *
 * <p>线程与资源归属：</p>
 * <ul>
 *   <li>gRPC 回调线程：处理 OpenSession 帧与创建订阅流，执行纯内存 AP 操作；</li>
 *   <li>推送发送线程池（{@link #PUSH_THREAD_COUNT} 个命名线程）：PushStreamSession 串行编码与发送，
 *       与 AP 写路径隔离；</li>
 *   <li>推送合并调度线程：{@link PushDispatcher#start()} 内部创建；</li>
 *   <li>维护调度线程：{@link MaintenanceScheduler} 单线程，负责宽限期与 TTL 清理。</li>
 * </ul>
 *
 * <p>生命周期：{@link #start()} 幂等；{@link #stop()} 先停止接收新 RPC 并等待在途调用收尾，
 * 再停止推送分发与维护调度，最后关闭推送线程池，保证关闭过程中不再写入已关闭的流。</p>
 */
public final class DiscoveryNodeServer {
    /** 推送发送线程数：单连接串行由 PushStreamSession 保证，多连接并行度由该池提供。 */
    private static final int PUSH_THREAD_COUNT = 4;
    /** 优雅停机等待 gRPC 在途请求结束的最长秒数。 */
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5L;

    /** 启动选项（节点身份、epoch、监听地址、配置）。 */
    private final ServerOptions options;
    /** 注入时钟：生产为系统时钟，测试可注入手动时钟驱动宽限期/TTL。 */
    private final Clock clock;
    /** 单节点 AP 状态机门面。 */
    private final ApEngine engine;
    /** 订阅注册表：由 DiscoveryServiceImpl 与 PushDispatcher 共享同一实例。 */
    private final SubscriptionRegistry subscriptions;
    /** 推送分发引擎：监听 AP 变更并合并窗口后扇出完整快照。 */
    private final PushDispatcher dispatcher;
    /** 推送发送线程池：隔离 gRPC 流发送与 AP 写路径。 */
    private final ExecutorService pushExecutor;
    /** 后台维护调度器：宽限期与 TTL 清理。 */
    private final MaintenanceScheduler maintenance;
    /** 集群运行时：SWIM 成员、AP 同步、摘要修复；单节点模式（无种子）为 null。 */
    private final ClusterRuntime clusterRuntime;
    /** CP 运行时：Raft 强一致元数据与合并视图投影；未启用 CP 时为 null。 */
    private final CpRuntime cpRuntime;
    /** 节点级共享指标注册表：聚合 CP/探测/管理面可观测指标。 */
    private final MetricsRegistry metrics;
    /** 主动健康探测调度器；探测未启用时为 null。 */
    private final ProbeScheduler probeScheduler;
    /** 数据面策略守卫（CP 命名空间启停/本地配额）；未启用 CP 时为 null。 */
    private final DataPlanePolicyGuard policyGuard;
    /** 管理 HTTP 适配层；未启用管理面时为 null。 */
    private final AdminHttpServer adminHttpServer;
    /** 启动幂等开关。 */
    private final AtomicBoolean started = new AtomicBoolean(false);
    /** 启动成功后的 gRPC Server 实例，未启动时为 null；volatile 保证管理线程读取端口可见性。 */
    private volatile Server grpcServer;

    /**
     * 使用生产系统时钟构造服务实例。
     *
     * @param options 启动选项，不能为空
     */
    public DiscoveryNodeServer(ServerOptions options) {
        this(options, SystemClock.INSTANCE);
    }

    /**
     * 使用注入时钟构造服务实例（测试用 {@code ManualClock} 驱动时间）。
     *
     * @param options 启动选项，不能为空
     * @param clock   时钟，不能为空
     */
    public DiscoveryNodeServer(ServerOptions options, Clock clock) {
        this.options = Objects.requireNonNull(options, "options");
        this.clock = Objects.requireNonNull(clock, "clock");
        RegistryConfig config = options.config();
        // 装配顺序遵循依赖方向：foundation -> ap-core -> ap-push -> server-grpc -> server。
        // 节点级共享指标注册表：CP 运行时与探测调度器共用，管理面 /metrics 输出同一快照。
        this.metrics = new MetricsRegistry();
        this.engine = new ApEngine(options.nodeId(), options.epoch(), config, clock, null, metrics);
        this.subscriptions = new SubscriptionRegistry();
        // CP 启用时先创建 CP 运行时（对象装配、不启动 Raft），把同一投影缓存注入推送分发器，
        // 使推送链路能读取 AP+CP 合并视图；CP 未启用时保持 M1 纯 AP 推送行为。
        this.cpRuntime = options.cpEnabled() ? new CpRuntime(engine, options, clock, metrics) : null;
        this.dispatcher = this.cpRuntime == null
                ? new PushDispatcher(engine, subscriptions, clock, config, metrics)
                : new PushDispatcher(engine, subscriptions, clock, config, this.cpRuntime.projectionCache(), metrics);
        this.pushExecutor = Executors.newFixedThreadPool(PUSH_THREAD_COUNT,
                new NamedThreadFactory("weaver-push-sender", true));
        this.maintenance = new MaintenanceScheduler(engine, config);
        this.clusterRuntime = options.seeds().isEmpty() ? null
                : new ClusterRuntime(engine, config, clock, options.advertiseHost(), options.port(),
                        options.upEpoch(), options.seeds(), metrics);
        this.probeScheduler = createProbeScheduler();
        // CP 启用时在数据面入口（注册/订阅/快照拉取）执行命名空间启停与本地近似配额校验。
        this.policyGuard = cpRuntime == null ? null : new DataPlanePolicyGuard(engine,
                new Supplier<CpViewState>() {
                    @Override
                    public CpViewState get() {
                        return cpRuntime.projectionCache().state();
                    }
                });
        // 管理面只做对象装配与配置校验，不启动监听；真实端口在 launch() 成功启动数据面后绑定。
        this.adminHttpServer = options.adminEnabled() ? createAdminHttpServer() : null;
    }

    /**
     * 按配置装配主动健康探测调度器（未启动）。
     *
     * <p>探测未启用时返回 null（不创建探测线程池）；启用时构造 CP 投影供应器与 ALIVE 节点供应器，
     * 使用默认 TCP/HTTP 探测传输与节点级共享指标注册表。</p>
     *
     * @return 探测调度器或 null
     */
    private ProbeScheduler createProbeScheduler() {
        final GlobalProbePolicy policy = GlobalProbePolicy.from(options.config());
        if (!policy.enabled()) {
            return null;
        }
        final Supplier<CpViewState> cpStateSupplier = cpRuntime == null ? null : new Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return cpRuntime.projectionCache().state();
            }
        };
        Supplier<List<String>> aliveNodesSupplier = new Supplier<List<String>>() {
            @Override
            public List<String> get() {
                return aliveProbeNodes();
            }
        };
        return new ProbeScheduler(engine, cpStateSupplier, aliveNodesSupplier, new DefaultProbeTransport(),
                policy, clock, metrics);
    }

    /**
     * 返回当前可用于探测指派的 ALIVE 节点列表（含本节点，按 nodeId 排序去重）。
     *
     * <p>单节点模式仅返回本节点；集群模式基于 SWIM 本节点状态与成员快照，只纳入 ALIVE 成员；
     * 不含任何 ALIVE 节点时返回空列表，探测调度器据此保持最后已知健康状态。</p>
     *
     * @return ALIVE 节点 ID 列表
     */
    private List<String> aliveProbeNodes() {
        if (clusterRuntime == null) {
            return Collections.singletonList(engine.localSourceNodeId());
        }
        TreeSet<String> nodes = new TreeSet<String>();
        MemberState local = clusterRuntime.swimRuntime().localState();
        if (local.status() == MemberStatus.ALIVE) {
            nodes.add(local.nodeId());
        }
        for (MemberState member : clusterRuntime.swimRuntime().membersSnapshot()) {
            if (member.status() == MemberStatus.ALIVE) {
                nodes.add(member.nodeId());
            }
        }
        return new ArrayList<String>(nodes);
    }

    /**
     * 装配管理 HTTP 适配层（未启动）。
     *
     * <p>装配流程：以服务端管理配置构造 {@link AdminServerConfig} → 通过 {@link AdminPortsFactory}
     * 把当前运行时组件投影为 {@link AdminPorts} → 使用注入时钟（若同时实现 {@link TickSource}）
     * 或系统单调时钟构造 {@link AdminHttpServer}。</p>
     *
     * @return 管理 HTTP 服务器实例（尚未启动）
     */
    private AdminHttpServer createAdminHttpServer() {
        AdminServerConfig adminConfig = AdminServerConfig.builder()
                .host(options.adminHost())
                .port(options.adminPort())
                .tokenSpecs(options.adminTokens())
                .auditLogFile(options.adminAuditLogFile())
                .build();
        AdminPorts ports = AdminPortsFactory.create(engine, subscriptions, dispatcher, clusterRuntime, cpRuntime,
                metrics, createHealthPort(), clock, options, new IntSupplier() {
                    @Override
                    public int getAsInt() {
                        // 延迟到查询时读取，保证 port=0 场景返回真实绑定端口。
                        int actualPort = port();
                        return actualPort > 0 ? actualPort : options.port();
                    }
                });
        TickSource tickSource = clock instanceof TickSource ? (TickSource) clock : SystemClock.INSTANCE;
        return new AdminHttpServer(adminConfig, ports, clock, tickSource);
    }

    /**
     * 构造健康/就绪检查端口：仅聚合已启用组件，所有检查均为非阻塞只读状态读取。
     *
     * @return 健康端口（永不为 null）
     */
    private HealthPort createHealthPort() {
        List<AdminHealthAdapter.Check> checks = new ArrayList<AdminHealthAdapter.Check>();
        // gRPC 数据面：管理面启动时已绑定，运行期检查 Server 是否已关闭。
        checks.add(new AdminHealthAdapter.Check("grpc", new BooleanSupplier() {
            @Override
            public boolean getAsBoolean() {
                Server server = grpcServer;
                return server != null && !server.isShutdown();
            }
        }));
        if (cpRuntime != null) {
            checks.add(new AdminHealthAdapter.Check("cp", new BooleanSupplier() {
                @Override
                public boolean getAsBoolean() {
                    return cpRuntime.raftNode().isStarted();
                }
            }));
        }
        if (clusterRuntime != null) {
            checks.add(new AdminHealthAdapter.Check("cluster", new BooleanSupplier() {
                @Override
                public boolean getAsBoolean() {
                    return clusterRuntime.isStarted();
                }
            }));
        }
        if (probeScheduler != null) {
            checks.add(new AdminHealthAdapter.Check("probe", new BooleanSupplier() {
                @Override
                public boolean getAsBoolean() {
                    return probeScheduler.isStarted();
                }
            }));
        }
        return new AdminHealthAdapter(options.nodeId(), clock, checks);
    }

    /**
     * 启动服务：启动推送分发与维护调度，构建并启动 gRPC Server。
     * 幂等：已启动时再次调用无效果。
     *
     * @throws IllegalStateException gRPC 端口绑定失败时（此时已回滚已启动的组件）
     */
    public void start() {
        launch(NettyServerBuilder.forAddress(new InetSocketAddress(options.host(), options.port())));
    }

    /**
     * 测试/嵌入式入口：使用调用方提供的 {@link ServerBuilder} 启动同一套服务装配。
     *
     * <p>仅用于进程内测试（{@code InProcessServerBuilder}）或嵌入式宿主，不改变生产
     * {@link #start()} 的 Netty 监听路径。</p>
     *
     * @param builder 已指定监听目标或 in-process 名称的 ServerBuilder
     */
    void startOn(ServerBuilder<?> builder) {
        launch(builder);
    }

    /** 统一的启动流程：幂等保护、拉起后台组件、向 ServerBuilder 注册服务并启动。 */
    private void launch(ServerBuilder<?> builder) {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            dispatcher.start();
            maintenance.start();
            if (cpRuntime != null) {
                cpRuntime.start();
            }
            DiscoveryServiceImpl discovery = new DiscoveryServiceImpl(engine, options.config(),
                    subscriptions, dispatcher, pushExecutor,
                    cpRuntime == null ? null : cpRuntime.controlService(), metrics, policyGuard);
            if (clusterRuntime != null) {
                builder.addService(clusterRuntime.service());
            }
            // addService 由 ServerBuilder 记录，build().start() 才真正绑定端口。
            grpcServer = builder.addService(discovery).build().start();
            if (clusterRuntime != null) {
                int boundPort = grpcServer.getPort();
                if (boundPort > 0) {
                    // port=0 场景：回填内核分配的真实端口，保证 Gossip 对外通告正确地址。
                    clusterRuntime.updateLocalEndpoint(options.advertiseHost(), boundPort);
                }
                clusterRuntime.start();
            }
            if (probeScheduler != null) {
                // 探测调度在数据面与集群成员端点就绪后启动，保证指派视图稳定。
                probeScheduler.start();
            }
            if (adminHttpServer != null) {
                try {
                    // 管理面最后启动：确保数据面端口已绑定、集群成员端口已回填，查询视图完整。
                    adminHttpServer.start();
                } catch (IOException e) {
                    throw new IllegalStateException("failed to start admin http server on "
                            + options.adminHost() + ":" + options.adminPort(), e);
                }
            }
        } catch (IOException e) {
            // 启动失败（如端口被占用）：回滚已拉起的后台线程并终止进程内资源，服务器实例不可再次启动。
            rollbackStart();
            throw new IllegalStateException("failed to start discovery node server on "
                    + options.host() + ":" + options.port(), e);
        } catch (RuntimeException e) {
            // 非受检异常同样必须回滚，避免遗留后台线程。
            rollbackStart();
            throw e;
        }
    }

    /**
     * 启动失败时的统一回滚：按与管理面/数据面依赖相反的顺序释放已启动资源。
     *
     * <p>回滚流程：关闭管理 HTTP（若已启动）→ 立即终止已绑定的 gRPC Server（若已启动）→
     * 停止集群运行时 → 停止 CP 运行时 → 停止推送分发与维护调度 → 关闭推送线程池。</p>
     */
    private void rollbackStart() {
        started.set(false);
        stopAdminHttpServer();
        stopProbeScheduler();
        if (grpcServer != null) {
            try {
                grpcServer.shutdownNow();
            } catch (RuntimeException ignored) {
                // 回滚阶段不因二次关闭异常覆盖原始启动失败原因。
            }
            grpcServer = null;
        }
        stopClusterRuntime();
        stopCpRuntime();
        dispatcher.stop();
        maintenance.stop();
        pushExecutor.shutdownNow();
    }

    /**
     * 停止服务：立即停止接收新 RPC，等待在途调用收尾（最长 {@link #SHUTDOWN_TIMEOUT_SECONDS} 秒），
     * 然后停止推送分发、维护调度并关闭推送线程池。幂等且可重复调用。
     */
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        // 管理面独立关闭：先停管理 HTTP，避免停机过程中继续接受管理查询/动作。
        stopAdminHttpServer();
        // 再停主动探测，避免停机过程中继续探测并写健康 overlay。
        stopProbeScheduler();
        // 先关闭 gRPC 入口，避免停机期间继续创建新会话/新订阅。
        if (grpcServer != null) {
            grpcServer.shutdown();
            try {
                if (!grpcServer.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    grpcServer.shutdownNow();
                }
            } catch (InterruptedException e) {
                grpcServer.shutdownNow();
                Thread.currentThread().interrupt();
            }
            grpcServer = null;
        }
        // 再停止内部驱动，顺序保证不会向已终止的流继续分发快照。
        stopClusterRuntime();
        stopCpRuntime();
        dispatcher.stop();
        maintenance.stop();
        pushExecutor.shutdownNow();
    }

    /**
     * 阻塞等待 gRPC Server 终止（供进程入口 main 使用）。未启动时立即返回。
     *
     * @throws InterruptedException 等待被中断时
     */
    public void awaitTermination() throws InterruptedException {
        Server server = grpcServer;
        if (server != null) {
            server.awaitTermination();
        }
    }

    /**
     * 当前实际监听端口：已启动时取 gRPC Server 真实端口（支持 port=0），未启动时返回配置端口。
     *
     * @return 监听端口
     */
    public int port() {
        Server server = grpcServer;
        return server == null ? options.port() : server.getPort();
    }

    /**
     * 当前管理 HTTP 实际监听端口：已启动时取真实绑定端口（支持 adminPort=0），
     * 未启用或未启动时返回配置端口。
     *
     * @return 管理 HTTP 端口
     */
    public int adminPort() {
        AdminHttpServer server = adminHttpServer;
        return server != null && server.isRunning() ? server.port() : options.adminPort();
    }

    /** @return 管理 HTTP 服务器实例；未启用管理面时返回 null */
    public AdminHttpServer adminHttpServer() {
        return adminHttpServer;
    }

    /** @return 启动选项 */
    public ServerOptions options() {
        return options;
    }

    /** @return AP 状态机门面（嵌入式装配与测试访问单节点状态） */
    public ApEngine engine() {
        return engine;
    }

    /** @return 订阅注册表 */
    public SubscriptionRegistry subscriptions() {
        return subscriptions;
    }

    /** @return 推送分发引擎 */
    public PushDispatcher dispatcher() {
        return dispatcher;
    }

    /** @return 集群运行时；单节点模式（未配置种子）返回 null */
    public ClusterRuntime clusterRuntime() {
        return clusterRuntime;
    }

    /** @return CP 运行时；未启用 CP 时返回 null */
    public CpRuntime cpRuntime() {
        return cpRuntime;
    }

    /** @return 节点级共享指标注册表 */
    public MetricsRegistry metrics() {
        return metrics;
    }

    /** @return 主动健康探测调度器；未启用探测时返回 null */
    public ProbeScheduler probeScheduler() {
        return probeScheduler;
    }

    /** 停止集群运行时（空安全）：回滚与正常停机共用，避免重复代码。 */
    private void stopClusterRuntime() {
        if (clusterRuntime != null) {
            clusterRuntime.stop();
        }
    }

    /** 停止 CP 运行时（空安全）：回滚与正常停机共用，避免重复代码。 */
    private void stopCpRuntime() {
        if (cpRuntime != null) {
            cpRuntime.stop();
        }
    }

    /** 停止管理 HTTP 服务器（空安全）：回滚与正常停机共用。 */
    private void stopAdminHttpServer() {
        if (adminHttpServer != null) {
            adminHttpServer.stop();
        }
    }

    /** 停止主动健康探测调度器（空安全）：回滚与正常停机共用。 */
    private void stopProbeScheduler() {
        if (probeScheduler != null) {
            probeScheduler.stop();
        }
    }
}
