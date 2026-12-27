package com.meepio.middleware.weaver.server.cluster;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.membership.epoch.EpochRegistry;
import com.meepio.middleware.weaver.ap.membership.member.MemberState;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;
import com.meepio.middleware.weaver.ap.membership.swim.GossipMessage;
import com.meepio.middleware.weaver.ap.membership.swim.SwimListener;
import com.meepio.middleware.weaver.ap.membership.swim.SwimRuntime;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnounceAck;
import com.meepio.middleware.weaver.ap.sync.api.EpochAnnouncement;
import com.meepio.middleware.weaver.ap.sync.coordinator.ApSyncCoordinator;
import com.meepio.middleware.weaver.ap.sync.repair.ServiceDigestRepairer;
import com.meepio.middleware.weaver.ap.sync.sender.ClusterSyncSender;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import com.meepio.middleware.weaver.server.grpc.service.ClusterServiceImpl;
import com.meepio.middleware.weaver.server.grpc.transport.ClusterPeerResolver;
import com.meepio.middleware.weaver.server.grpc.transport.DefaultClusterPeerResolver;
import com.meepio.middleware.weaver.server.grpc.transport.GrpcMembershipTransport;
import com.meepio.middleware.weaver.server.grpc.transport.GrpcSyncTransport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 集群运行时：把 M1b 的成员探测（SWIM）、AP 变更同步、Gap/快照补齐与摘要修复装配成一个可启停组件。
 * <p>
 * 职责边界（全部围绕 AP 链路，不涉及 CP/Raft）：
 * <ul>
 *   <li><b>成员层</b>：{@link SwimRuntime} 按 {@code swimGossipIntervalMs} 周期执行
 *       {@code probeOnce → tick → gossip 扩散}；Gossip 学到的成员端点写回
 *       {@link ClusterPeerResolver}，供同步传输按 nodeId 建连；</li>
 *   <li><b>同步层</b>：每个同步周期对所有非 DEAD 对等节点 × 本地全部服务调用
 *       {@link ClusterSyncSender#pump} 推送增量；对 {@link ApSyncCoordinator#pendingKeys()}
 *       中的 Gap/快照待办调用 {@code syncStep}；对发送端标记的待补拉项提前触发摘要修复；</li>
 *   <li><b>摘要层</b>：按 {@code digestIntervalMs} 周期对非 DEAD 对等节点做摘要校验，
 *       只由 nodeId 字典序较小的一方发起（由 {@link ServiceDigestRepairer} 内部裁决）；</li>
 *   <li><b>日志维护</b>：同步周期顺带对本地服务执行 {@code pruneOriginLog}，按保留窗口裁剪源日志；</li>
 *   <li><b>源生命周期</b>：监听 SWIM 事件——DEAD 宽限期到期且二次校验仍为 DEAD 才按服务驱逐该源；
 *       更高 incarnation 恢复 ALIVE 时取消驱逐并触发各服务快照重新对齐。</li>
 * </ul>
 * <p>
 * 线程模型：
 * <ul>
 *   <li>{@link ScheduledExecutorService} 固定 3 个命名线程，分别承载成员、同步、摘要三类周期任务；
 *       每个任务自身不会重入并发（{@code scheduleWithFixedDelay} 语义），因此状态推进串行；</li>
 *   <li>SWIM 监听器回调在成员运行时锁内触发，<b>绝不允许阻塞</b>，因此统一投递回本调度器异步执行；</li>
 *   <li>推送批次通过 {@link GrpcSyncTransport} 的内部有界队列 + 后台线程发送，调度线程只做非阻塞入队；</li>
 *   <li>拉取型 RPC（Gap/快照/摘要）在专用调度线程执行，不占用 AP 分片线程与 gRPC 回调线程。</li>
 * </ul>
 * <p>
 * 生命周期：{@link #start()} 幂等启动调度并加入种子；{@link #stop()} 先停止调度，再关闭推送传输与
 * 通道解析器；{@link #updateLocalEndpoint(String, int)} 用于 {@code port=0} 绑定后回填真实监听端口。
 */
public final class ClusterRuntime implements AutoCloseable {
    /** 日志入口。 */
    private static final Logger LOG = LoggerFactory.getLogger(ClusterRuntime.class);
    /** 同步/成员周期调度的线程数：成员、同步、摘要各占一个，互不阻塞。 */
    private static final int SCHEDULER_THREADS = 3;
    /** 同步周期上界（毫秒）：即使 SWIM 周期配置较长，也保证变更推送的调度粒度不超过 500ms。 */
    private static final long MAX_SYNC_INTERVAL_MS = 500L;
    /** 同步周期下界（毫秒），避免配置为 0 造成忙轮询。 */
    private static final long MIN_SYNC_INTERVAL_MS = 50L;

    /** 本节点 ID。 */
    private final String localNodeId;
    /** 全局配置。 */
    private final RegistryConfig config;
    /** 注入时钟。 */
    private final Clock clock;
    /** 本地 AP 引擎。 */
    private final ApEngine engine;
    /** 对等节点端点解析器（节点 ID → host:port → 复用通道）。 */
    private final ClusterPeerResolver resolver;
    /** gRPC 同步传输实现。 */
    private final GrpcSyncTransport syncTransport;
    /** gRPC 成员传输实现（同时实现 PingForwarder 供 ClusterServiceImpl 处理代理 Ping）。 */
    private final GrpcMembershipTransport membershipTransport;
    /** 远端 epoch 水位注册表，供 AnnounceEpoch 防回退裁决。 */
    private final EpochRegistry epochRegistry;
    /** AP 同步协调器（Gap 缓冲、快照对齐、批次应用）。 */
    private final ApSyncCoordinator coordinator;
    /** SWIM 成员运行时。 */
    private final SwimRuntime swimRuntime;
    /** 增量推送发送器。 */
    private final ClusterSyncSender syncSender;
    /** 摘要校验与修复器。 */
    private final ServiceDigestRepairer digestRepairer;
    /** 对外暴露的集群 gRPC 服务实现。 */
    private final ClusterServiceImpl clusterService;
    /** 集群后台调度器。 */
    private final ScheduledExecutorService scheduler;
    /** 种子节点列表（不可变）。 */
    private final List<SeedNode> seeds;
    /** 启动幂等开关。 */
    private final AtomicBoolean started = new AtomicBoolean(false);
    /** 已成功接受本节点 epoch 通告的对等节点集合；成员恢复 ALIVE 时移除以重新通告。 */
    private final Set<String> epochAckedPeers = Collections.newSetFromMap(
            new ConcurrentHashMap<String, Boolean>());
    /** 可选节点级指标注册表；null 表示不采集集群指标。 */
    private final MetricsRegistry metrics;

    /**
     * 生产构造：使用默认网络通道解析器。
     *
     * @param engine        本地 AP 引擎，不能为空
     * @param config        全局配置，不能为空
     * @param clock         注入时钟，不能为空
     * @param advertiseHost 本节点对外通告地址，不能为空
     * @param advertisePort 本节点对外通告端口；0 表示等待启动后通过
     *                      {@link #updateLocalEndpoint(String, int)} 回填
     * @param upEpoch       SWIM 成员代次，必须非负；通常随 AP epoch 同步递增
     * @param seeds         集群种子节点列表，允许为空
     */
    public ClusterRuntime(ApEngine engine, RegistryConfig config, Clock clock, String advertiseHost,
                          int advertisePort, long upEpoch, List<SeedNode> seeds) {
        this(engine, config, clock, advertiseHost, advertisePort, upEpoch, seeds,
                DefaultClusterPeerResolver.forNetwork(), null);
    }

    /**
     * 生产构造并接入节点级指标注册表。
     *
     * @param engine        本地 AP 引擎，不能为空
     * @param config        全局配置，不能为空
     * @param clock         注入时钟，不能为空
     * @param advertiseHost 本节点对外通告地址，不能为空
     * @param advertisePort 本节点对外通告端口
     * @param upEpoch       SWIM 成员代次，必须非负
     * @param seeds         集群种子节点列表，允许为空
     * @param metrics       节点级指标注册表，可为 null
     */
    public ClusterRuntime(ApEngine engine, RegistryConfig config, Clock clock, String advertiseHost,
                          int advertisePort, long upEpoch, List<SeedNode> seeds, MetricsRegistry metrics) {
        this(engine, config, clock, advertiseHost, advertisePort, upEpoch, seeds,
                DefaultClusterPeerResolver.forNetwork(), metrics);
    }

    /**
     * 可注入解析器的构造：用于进程内测试（注入基于 {@code InProcessChannel} 的解析器）。
     * <p>
     * 注意：{@code resolver} 的生命周期归属本运行时，{@link #stop()} 会关闭它。
     *
     * @param engine        本地 AP 引擎，不能为空
     * @param config        全局配置，不能为空
     * @param clock         注入时钟，不能为空
     * @param advertiseHost 本节点对外通告地址，不能为空
     * @param advertisePort 本节点对外通告端口
     * @param upEpoch       SWIM 成员代次，必须非负
     * @param seeds         集群种子节点列表，允许为空
     * @param resolver      端点解析器，不能为空
     */
    public ClusterRuntime(ApEngine engine, RegistryConfig config, Clock clock, String advertiseHost,
                          int advertisePort, long upEpoch, List<SeedNode> seeds,
                          ClusterPeerResolver resolver) {
        this(engine, config, clock, advertiseHost, advertisePort, upEpoch, seeds, resolver, null);
    }

    /**
     * 可注入解析器与指标注册表的全量构造（测试/组合根使用）。
     *
     * @param engine        本地 AP 引擎，不能为空
     * @param config        全局配置，不能为空
     * @param clock         注入时钟，不能为空
     * @param advertiseHost 本节点对外通告地址，不能为空
     * @param advertisePort 本节点对外通告端口
     * @param upEpoch       SWIM 成员代次，必须非负
     * @param seeds         集群种子节点列表，允许为空
     * @param resolver      端点解析器，不能为空
     * @param metrics       节点级指标注册表，可为 null
     */
    public ClusterRuntime(ApEngine engine, RegistryConfig config, Clock clock, String advertiseHost,
                          int advertisePort, long upEpoch, List<SeedNode> seeds,
                          ClusterPeerResolver resolver, MetricsRegistry metrics) {
        if (engine == null || config == null || clock == null || resolver == null) {
            throw new IllegalArgumentException("engine, config, clock, resolver are required");
        }
        if (advertiseHost == null || advertiseHost.trim().isEmpty()) {
            throw new IllegalArgumentException("advertiseHost must not be empty");
        }
        if (upEpoch < 0L) {
            throw new IllegalArgumentException("upEpoch must be non-negative: " + upEpoch);
        }
        this.localNodeId = engine.localSourceNodeId();
        this.config = config;
        this.clock = clock;
        this.engine = engine;
        this.resolver = resolver;
        this.metrics = metrics;
        this.seeds = seeds == null ? Collections.<SeedNode>emptyList()
                : Collections.unmodifiableList(new java.util.ArrayList<SeedNode>(seeds));
        // 依赖顺序：epoch 注册表 → 同步协调器 → 传输实现 → 成员运行时 → gRPC 服务 → 上层调度器。
        this.epochRegistry = new EpochRegistry();
        this.coordinator = new ApSyncCoordinator(engine, config, clock);
        this.syncTransport = new GrpcSyncTransport(resolver, config, clock);
        this.syncSender = new ClusterSyncSender(engine, config, clock);
        // 推送失败回调只做内存标记（markRepairPending），绝不阻塞推送线程。
        this.syncTransport.setFailureListener(new SyncPushFailureListener(syncSender));
        this.membershipTransport = new GrpcMembershipTransport(resolver, config, clock);
        this.digestRepairer = new ServiceDigestRepairer(engine, coordinator, clock, metrics);
        this.swimRuntime = new SwimRuntime(localNodeId, advertiseHost, Math.max(0, advertisePort),
                engine.localEpoch(), upEpoch, config, membershipTransport,
                new RuntimeSwimListener(), clock);
        this.clusterService = new ClusterServiceImpl(engine, config, coordinator, epochRegistry,
                swimRuntime, membershipTransport, clock);
        this.scheduler = Executors.newScheduledThreadPool(SCHEDULER_THREADS,
                new NamedThreadFactory("weaver-cluster", true));
    }

    /**
     * 启动集群运行时；幂等。
     * <p>
     * 启动流程：把种子节点注册到端点解析器并从种子加入 SWIM 成员表 → 立即执行一轮 SWIM/Gossip
     * 以便快速学习成员 → 按周期调度成员、同步、摘要三类任务。初始 Gossip 不在此同步执行，
     * 避免阻塞宿主启动路径，统一交给调度线程。
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        long now = clock.currentTimeMillis();
        for (SeedNode seed : seeds) {
            if (localNodeId.equals(seed.nodeId())) {
                // 防止误把自身配置进种子导致自探测/自 Gossip 无效流量。
                continue;
            }
            resolver.register(seed.nodeId(), seed.host(), seed.port());
            try {
                swimRuntime.addSeed(new MemberState(seed.nodeId(), seed.host(), seed.port(),
                        0L, 0L, MemberStatus.ALIVE, now, 0L), now);
            } catch (IllegalArgumentException invalid) {
                LOG.warn("skip invalid seed member: {}", seed, invalid);
            }
        }
        long swimInterval = Math.max(50L, config.swimGossipIntervalMs());
        long syncInterval = Math.max(MIN_SYNC_INTERVAL_MS, Math.min(MAX_SYNC_INTERVAL_MS, swimInterval));
        long digestInterval = Math.max(50L, config.digestIntervalMs());
        scheduleSafely("swim", swimInterval, new Runnable() {
            @Override
            public void run() {
                runSwimCycle();
            }
        });
        scheduleSafely("sync", syncInterval, new Runnable() {
            @Override
            public void run() {
                runSyncCycle();
            }
        });
        scheduleSafely("digest", digestInterval, new Runnable() {
            @Override
            public void run() {
                runDigestCycle();
            }
        });
        LOG.info("Weaver cluster runtime started: nodeId={}, epoch={}, seeds={}",
                localNodeId, engine.localEpoch(), seeds);
    }

    /**
     * 回填本节点实际监听地址与端口（{@code port=0} 绑定后调用）。
     *
     * @param host 对外通告地址；null 或空串时保持原值
     * @param port 实际监听端口，必须大于 0
     */
    public void updateLocalEndpoint(String host, int port) {
        swimRuntime.updateLocalEndpoint(host, port);
    }

    /**
     * 停止集群运行时并释放资源；幂等可重复调用。
     * <p>
     * 关闭顺序：先停止调度器（不再发起新同步/探测）→ 关闭推送传输（排空/终止发送线程）
     * → 关闭通道解析器，避免继续向已销毁的通道发送。
     */
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        scheduler.shutdownNow();
        try {
            syncTransport.close();
        } catch (RuntimeException ignored) {
            // 传输关闭异常不阻断后续解析器释放。
        }
        try {
            resolver.close();
        } catch (RuntimeException ignored) {
            // 解析器关闭幂等，忽略二次异常。
        }
        LOG.info("Weaver cluster runtime stopped: nodeId={}", localNodeId);
    }

    @Override
    public void close() {
        stop();
    }

    /** @return 对外暴露的集群 gRPC 服务实现 */
    public ClusterServiceImpl service() {
        return clusterService;
    }

    /** @return SWIM 成员运行时（诊断/测试用） */
    public SwimRuntime swimRuntime() {
        return swimRuntime;
    }

    /** @return AP 同步协调器（诊断/测试用） */
    public ApSyncCoordinator coordinator() {
        return coordinator;
    }

    /** @return epoch 水位注册表（诊断/测试用） */
    public EpochRegistry epochRegistry() {
        return epochRegistry;
    }

    /** @return 增量推送发送器（诊断/测试用） */
    public ClusterSyncSender syncSender() {
        return syncSender;
    }

    /**
     * 返回当前存活对端节点 ID 快照（不含本节点，也不含 SWIM 状态为 DEAD 的成员）。
     * <p>
     * 管理面计算「一次受控动作会影响多少对端」时使用本方法；返回值是调用时刻的拷贝，
     * 后续成员状态变化不会影响已返回的列表。
     *
     * @return 不可变存活对端 ID 列表
     */
    public List<String> livePeers() {
        return Collections.unmodifiableList(livePeerIds());
    }

    /**
     * 集群运行时是否已启动。
     *
     * <p>供管理面受控动作判断「集群调度是否已就绪」：未启动时投递的任务会被丢弃，
     * 管理面据此返回 {@code accepted=false} 而不是误报受理成功。</p>
     *
     * @return 已启动返回 true
     */
    public boolean isStarted() {
        return started.get();
    }

    /**
     * 管理面受控动作：异步触发一次指定服务的摘要校验与修复。
     *
     * <p>管理 HTTP 线程只负责把任务投递到集群调度线程，不在请求线程内发起任何对端 RPC，
     * 避免慢对端拖垮管理请求线程池。摘要修复器内部仍遵守「nodeId 较小方发起」与
     * 单服务 single-flight 约束；节点未启动或不在集群模式时返回 false。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @return true 表示任务已投递
     */
    public boolean triggerDigestCheck(final ServiceKey serviceKey) {
        if (serviceKey == null || !started.get()) {
            return false;
        }
        scheduler.execute(new Runnable() {
            @Override
            public void run() {
                for (String peer : livePeerIds()) {
                    if (localNodeId.compareTo(peer) >= 0) {
                        // 与周期摘要任务保持一致：只允许字典序较小方发起，避免双向修复踩踏。
                        continue;
                    }
                    try {
                        digestRepairer.checkAndRepair(localNodeId, peer, serviceKey, syncTransport);
                    } catch (RuntimeException failure) {
                        LOG.warn("admin digest trigger failed for peer {} service {}", peer, serviceKey, failure);
                    }
                }
            }
        });
        return true;
    }

    /**
     * 管理面受控动作：为指定服务向全部存活对端登记整源快照对齐请求。
     *
     * <p>只登记协调器待办（非阻塞内存写入），真正快照拉取由下一轮集群同步调度执行，
     * 保证管理动作不占用数据面分片线程与 RPC 线程；节点未启动或不在集群模式时返回 0。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @return 成功登记快照请求的对端数量
     */
    public int requestSnapshotSync(ServiceKey serviceKey) {
        if (serviceKey == null || !started.get()) {
            return 0;
        }
        int scheduled = 0;
        for (String peer : livePeerIds()) {
            if (localNodeId.equals(peer)) {
                continue;
            }
            coordinator.requestSnapshot(peer, serviceKey, "admin triggered snapshot sync");
            scheduled++;
        }
        return scheduled;
    }

    // ---------------------------------------------------------------------
    // 周期任务（包级可见的同步入口便于测试手动驱动，不依赖真实等待）
    // ---------------------------------------------------------------------

    /**
     * 执行一轮 SWIM 周期：探测一个成员 → 推进 SUSPECT/DEAD 计时与驱逐 → 向 fanout 个成员扩散 Gossip
     * → 把 Gossip 学到的成员端点写回解析器。
     * <p>
     * 单步异常被隔离，保证调度线程不会因单次 RPC 失败而退出。
     */
    void runSwimCycle() {
        try {
            swimRuntime.probeOnce(clock.currentTimeMillis());
        } catch (RuntimeException failure) {
            LOG.warn("SWIM probe cycle failed on node {}", localNodeId, failure);
        }
        try {
            swimRuntime.tick(clock.currentTimeMillis());
        } catch (RuntimeException failure) {
            LOG.warn("SWIM tick cycle failed on node {}", localNodeId, failure);
        }
        try {
            gossipRound();
        } catch (RuntimeException failure) {
            LOG.warn("SWIM gossip round failed on node {}", localNodeId, failure);
        }
        registerDiscoveredMembers();
    }

    /**
     * 执行一轮同步周期：
     * <ol>
     *   <li>对每个非 DEAD 对等节点补发 epoch 通告（未确认时）；</li>
     *   <li>对每个对等节点 × 本地服务推进增量推送（非阻塞入队）；</li>
     *   <li>推进协调器登记的 Gap/快照待办；</li>
     *   <li>对发送端待补拉项在本端为摘要发起方时提前校验修复；</li>
     *   <li>按保留窗口裁剪本地源变更日志。</li>
     * </ol>
     */
    void runSyncCycle() {
        Set<ServiceKey> services = engine.serviceKeys();
        List<String> peers = livePeerIds();
        for (String peer : peers) {
            try {
                announceIfNeeded(peer);
            } catch (RuntimeException failure) {
                LOG.warn("epoch announce to {} failed on node {}", peer, localNodeId, failure);
            }
            for (ServiceKey serviceKey : services) {
                try {
                    ClusterSyncSender.PumpOutcome outcome = syncSender.pump(peer, serviceKey, syncTransport);
                    if (metrics != null && outcome == ClusterSyncSender.PumpOutcome.QUEUE_FULL_DROPPED) {
                        metrics.increment(MetricNames.CLUSTER_SYNC_QUEUE_FULL_DROP_TOTAL);
                    }
                } catch (RuntimeException failure) {
                    LOG.warn("sync push to {} for {} failed", peer, serviceKey, failure);
                }
            }
        }
        // 协调器待办：Gap 拉取 / 快照拉取。source 节点可能未在当前 live 列表中（例如刚刚恢复），
        // 只要求端点已知且成员不是 DEAD。
        for (ApSyncCoordinator.PeerServiceKey key : coordinator.pendingKeys()) {
            String source = key.sourceNodeId();
            if (localNodeId.equals(source) || resolver.endpoint(source) == null) {
                continue;
            }
            if (isDead(source)) {
                continue;
            }
            try {
                ApSyncCoordinator.StepOutcome outcome = coordinator.syncStep(source, source, key.serviceKey(),
                        syncTransport);
                if (metrics != null) {
                    if (outcome == ApSyncCoordinator.StepOutcome.GAP_REPAIRED) {
                        metrics.increment(MetricNames.AP_GAP_REPAIR_TOTAL);
                    } else if (outcome == ApSyncCoordinator.StepOutcome.SNAPSHOT_INSTALLED) {
                        metrics.increment(MetricNames.AP_SNAPSHOT_SYNC_TOTAL);
                    } else if (outcome == ApSyncCoordinator.StepOutcome.AWAITING_RETRY) {
                        metrics.increment(MetricNames.AP_SYNC_RETRY_TOTAL);
                    }
                }
            } catch (RuntimeException failure) {
                LOG.warn("sync step for source {} service {} failed", source, key.serviceKey(), failure);
            }
        }
        // 推送失败的待补拉项：若本端是摘要发起方（nodeId 较小），立即做一次摘要对齐加速收敛；
        // 否则依赖对端发起或下一轮推送重试。
        for (ClusterSyncSender.PeerServiceKey key : syncSender.pendingRepairKeys()) {
            String peer = key.peer();
            if (localNodeId.compareTo(peer) >= 0 || resolver.endpoint(peer) == null || isDead(peer)) {
                continue;
            }
            try {
                digestRepairer.checkAndRepair(localNodeId, peer, key.serviceKey(), syncTransport);
            } catch (RuntimeException failure) {
                LOG.warn("repair digest for peer {} service {} failed", peer, key.serviceKey(), failure);
            }
        }
        // 源变更日志周期裁剪：按时间窗口/字节/条数/节点预算触发，墓碑跟随日志同步清理。
        long now = clock.currentTimeMillis();
        for (ServiceKey serviceKey : services) {
            try {
                engine.pruneOriginLog(serviceKey, now);
            } catch (RuntimeException failure) {
                LOG.warn("prune origin log for {} failed", serviceKey, failure);
            }
        }
    }

    /**
     * 执行一轮摘要校验周期：对每个服务 × 每个非 DEAD 对等节点调用摘要修复器。
     * <p>
     * 修复器内部保证：只有 nodeId 字典序较小的一方真正发起请求；同一服务 single-flight；
     * 摘要不一致时优先按 anchor 拉增量，无法解释时再拉整服务内部快照对齐。
     */
    void runDigestCycle() {
        Set<ServiceKey> services = engine.serviceKeys();
        List<String> peers = livePeerIds();
        for (ServiceKey serviceKey : services) {
            for (String peer : peers) {
                if (localNodeId.compareTo(peer) >= 0) {
                    // 字典序较大方不发起摘要请求，避免双向同时修复踩踏。
                    continue;
                }
                try {
                    digestRepairer.checkAndRepair(localNodeId, peer, serviceKey, syncTransport);
                } catch (RuntimeException failure) {
                    LOG.warn("digest cycle failed for peer {} service {}", peer, serviceKey, failure);
                }
            }
        }
    }

    /** 执行一轮 Gossip 扩散：构造成员向量并发送给 fanout 目标，合并响应。 */
    private void gossipRound() {
        long now = clock.currentTimeMillis();
        List<String> targets = swimRuntime.selectGossipTargets(now);
        if (targets.isEmpty()) {
            return;
        }
        GossipMessage message = swimRuntime.gossipMessage(now);
        for (String target : targets) {
            GossipMessage response = membershipTransport.gossip(target, message);
            if (response == null) {
                continue;
            }
            try {
                SwimRuntime.GossipOutcome outcome = swimRuntime.handleGossip(response, clock.currentTimeMillis());
                if (metrics != null && outcome != null && outcome.selfRefuted()) {
                    metrics.increment(MetricNames.SWIM_INCARNATION_REFUTE_TOTAL);
                }
            } catch (RuntimeException failure) {
                LOG.warn("handle gossip from {} failed", target, failure);
            }
        }
    }

    /** 把成员表中已知的 host/port 写入解析器（仅当尚未登记，避免覆盖显式种子配置）。 */
    private void registerDiscoveredMembers() {
        for (MemberState member : swimRuntime.membersSnapshot()) {
            if (member.host() == null || member.host().trim().isEmpty() || member.port() <= 0) {
                continue;
            }
            resolver.registerIfAbsent(member.nodeId(), member.host(), member.port());
        }
    }

    /** 向指定对端发送一次 epoch 通告；成功接受后记录已确认集合。 */
    private void announceIfNeeded(String peer) {
        if (epochAckedPeers.contains(peer)) {
            return;
        }
        if (resolver.endpoint(peer) == null) {
            return;
        }
        MemberState localState = swimRuntime.localState();
        EpochAnnouncement announcement = new EpochAnnouncement(localNodeId, engine.localEpoch(),
                localState.upEpoch(), clock.currentTimeMillis());
        EpochAnnounceAck ack = syncTransport.announceEpoch(peer, announcement);
        if (ack == null) {
            return;
        }
        if (ack.accepted()) {
            epochAckedPeers.add(peer);
        } else {
            LOG.error("epoch announce rejected by {}: code={}, message={}, recordedEpoch={}",
                    peer, ack.code(), ack.message(), ack.recordedEpoch());
        }
    }

    /** 返回非 DEAD 且非本地的成员节点 ID 列表。 */
    private List<String> livePeerIds() {
        List<String> peers = new java.util.ArrayList<String>();
        for (MemberState member : swimRuntime.membersSnapshot()) {
            if (localNodeId.equals(member.nodeId()) || member.status() == MemberStatus.DEAD) {
                continue;
            }
            peers.add(member.nodeId());
        }
        return peers;
    }

    /** 判断成员当前是否 DEAD；未知成员不视为 DEAD（由端点/调用失败兜底）。 */
    private boolean isDead(String nodeId) {
        MemberState member = swimRuntime.member(nodeId);
        return member != null && member.status() == MemberStatus.DEAD;
    }

    /** 在已启动时向调度器提交异步任务；关闭后提交被静默拒绝。 */
    private void submit(final Runnable task) {
        if (!started.get()) {
            return;
        }
        try {
            scheduler.execute(new Runnable() {
                @Override
                public void run() {
                    try {
                        task.run();
                    } catch (RuntimeException failure) {
                        LOG.warn("cluster async task failed on node {}", localNodeId, failure);
                    }
                }
            });
        } catch (RejectedExecutionException shuttingDown) {
            // 运行时正在关闭：丢弃异步任务即可。
        }
    }

    /** 调度周期任务：首次延迟一个周期执行；任务内部异常已被各自 try/catch 隔离。 */
    private void scheduleSafely(String name, long intervalMs, final Runnable task) {
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                try {
                    task.run();
                } catch (RuntimeException failure) {
                    // 兜底：即使周期方法自身抛出异常也不能让调度链中断。
                    LOG.warn("cluster {} cycle crashed on node {}", name, localNodeId, failure);
                }
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * DEAD 宽限期到期后的源下线驱逐：必须在调度线程执行并二次校验成员仍为 DEAD。
     * <p>
     * 驱逐按每个服务真实 anchor epoch 精确执行：成员表里的 {@code apEpoch} 可能来自种子初始值 0
     * 或 Gossip 缓存，不能直接用于状态匹配；{@code evictSource} 要求 epoch 严格一致。
     *
     * @param sourceNodeId 被判定 DEAD 的源节点 ID
     */
    private void handleEvictionDue(String sourceNodeId) {
        MemberState current = swimRuntime.member(sourceNodeId);
        if (current == null || current.status() != MemberStatus.DEAD) {
            // 宽限期内收到更高 incarnation 的 ALIVE 证据：取消本次待执行驱逐。
            LOG.info("cancel source eviction for {}: member is no longer DEAD", sourceNodeId);
            return;
        }
        int evicted = 0;
        for (ServiceKey serviceKey : engine.serviceKeys()) {
            SourceAnchor anchor = engine.anchor(serviceKey, sourceNodeId);
            if (anchor == null) {
                continue;
            }
            try {
                evicted += engine.evictSource(serviceKey, sourceNodeId, anchor.epoch());
            } catch (RuntimeException failure) {
                LOG.warn("evict source {} from service {} failed", sourceNodeId, serviceKey, failure);
            }
        }
        LOG.warn("source eviction executed for DEAD member {}: evictedInstances={}", sourceNodeId, evicted);
        if (metrics != null && evicted > 0) {
            metrics.counter(MetricNames.AP_SOURCE_EVICTION_TOTAL).add(evicted);
        }
    }

    /**
     * 成员以更高 incarnation 恢复 ALIVE：取消待执行驱逐并触发各服务快照重新对齐。
     * <p>
     * 同时对已确认集合中的该节点执行清理，使本节点下一轮重新通告 epoch，避免对端重启丢失水位后
     * 无法感知本节点当前 epoch。
     *
     * @param nodeId 恢复的成员节点 ID
     */
    private void handleSourceRecovered(String nodeId) {
        epochAckedPeers.remove(nodeId);
        if (metrics != null) {
            metrics.increment(MetricNames.AP_SOURCE_RECOVERED_TOTAL);
        }
        for (ServiceKey serviceKey : engine.serviceKeys()) {
            try {
                coordinator.requestSnapshot(nodeId, serviceKey, "source recovered");
            } catch (RuntimeException failure) {
                LOG.warn("request snapshot after recovery of {} for {} failed", nodeId, serviceKey, failure);
            }
        }
        LOG.info("source recovered: {}; scheduled snapshot realignment", nodeId);
    }

    /**
     * SWIM 监听器：把成员事件转成非阻塞异步任务。
     * <p>
     * 关键约束：SUSPECT 不触发任何驱逐；只有 {@code onSourceEvictionDue}（DEAD 宽限期到期）才驱逐；
     * 回调发生在成员运行时锁内，这里绝不能直接执行 RPC 或访问会反向加锁的组件。
     */
    private final class RuntimeSwimListener implements SwimListener {
        @Override
        public void onMemberStatusChanged(MemberState member, MemberStatus previous) {
            LOG.info("SWIM member status changed: node={}, {} -> {} (upEpoch={}, incarnation={})",
                    member.nodeId(), previous, member.status(), member.upEpoch(), member.incarnation());
            if (metrics != null) {
                if (previous != MemberStatus.SUSPECT && member.status() == MemberStatus.SUSPECT) {
                    metrics.increment(MetricNames.SWIM_SUSPECT_TOTAL);
                }
                if (previous != MemberStatus.DEAD && member.status() == MemberStatus.DEAD) {
                    metrics.increment(MetricNames.SWIM_DEAD_TOTAL);
                }
                if (previous == MemberStatus.DEAD && member.status() == MemberStatus.ALIVE) {
                    metrics.increment(MetricNames.SWIM_RECOVER_TOTAL);
                }
            }
        }

        @Override
        public void onSourceDead(MemberState member) {
            // DEAD 仅告警与诊断；实例驱逐必须等宽限期到期后由 onSourceEvictionDue 触发。
            LOG.warn("SWIM member DEAD: node={}, upEpoch={}, incarnation={}; waiting eviction grace {}ms",
                    member.nodeId(), member.upEpoch(), member.incarnation(), config.sourceEvictionGraceMs());
        }

        @Override
        public void onSourceEvictionDue(final MemberState member) {
            final String nodeId = member.nodeId();
            submit(new Runnable() {
                @Override
                public void run() {
                    handleEvictionDue(nodeId);
                }
            });
        }

        @Override
        public void onSourceRecovered(final MemberState member) {
            final String nodeId = member.nodeId();
            submit(new Runnable() {
                @Override
                public void run() {
                    handleSourceRecovered(nodeId);
                }
            });
        }
    }

    /**
     * 推送失败回调适配：把传输层的失败通知转成发送器的内存待补拉标记。
     * <p>
     * 回调运行在推送发送线程，仅做 {@link ClusterSyncSender#markRepairPending}（并发集合写入），
     * 不发起任何 RPC，也不抛出异常影响发送线程。
     */
    private static final class SyncPushFailureListener implements
            com.meepio.middleware.weaver.server.grpc.transport.SyncPushFailureListener {
        /** 目标发送器。 */
        private final ClusterSyncSender sender;

        /** 绑定发送器。 */
        private SyncPushFailureListener(ClusterSyncSender sender) {
            this.sender = sender;
        }

        @Override
        public void onPushFailed(String peerNodeId, ServiceKey serviceKey, String reason) {
            sender.markRepairPending(peerNodeId, serviceKey);
        }
    }
}
