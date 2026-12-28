package com.meepio.middleware.weaver.ap.push.dispatch;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.listener.ServiceChangeListener;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.push.coalesce.DirtyCoalescer;
import com.meepio.middleware.weaver.ap.push.coalesce.DirtyEntry;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.bridge.CpServiceKeyAdapter;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.ap.push.view.ClientSnapshotAssembler;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.watch.CpViewChange;
import com.meepio.middleware.weaver.cp.view.watch.CpViewListener;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * 推送分发引擎：把 AP 状态变更经合并窗口收敛后，按服务扇出最新完整服务快照给订阅连接。
 * <p>
 * 数据流（单节点 AP，快照优先模式）：
 * <pre>
 * AP 写路径（分片锁内）
 *   └─ ServiceChangeListener.onServiceChanged(service, apRev)   // O(1) 只写脏标记，绝不阻塞
 *        └─ DirtyCoalescer.mark(service, apRev, cpRev, now)      // 窗口内多次变更合并
 *             └─ 定时 flushDue()（独立调度线程，不在分片线程执行）
 *                  ├─ 捕获 O(1) 内部快照引用 engine.captureInternalSnapshot(service)
 *                  ├─ 投影为 ClientServiceSnapshot（过滤墓碑、折叠健康、计算 viewDigest）
 *                  └─ 扇出到 SubscriptionRegistry 中该服务全部 PushSubscriber.offer()
 * </pre>
 * <p>
 * 关键约束：
 * <ul>
 *   <li>同一服务在合并窗口内的多次变更只装配/推送一次（发版风暴保护的第一道闸门）；</li>
 *   <li>装配与分发发生在独立调度线程，不占用 AP 分片线程；</li>
 *   <li>M1 只实现完整快照推送；DELTA 在 M2 接入且默认关闭（{@code disableDeltaPush=true}）；</li>
 *   <li>CP 合并视图：注入 {@link CpProjectionCache} 后，按服务读取 CP 投影（持久实例 + 策略 + 该服务 cpRev）与
 *       AP 视图合并；CP 投影变化通过 {@link CpViewListener} 只标记受影响服务，无关服务的 CP 写不触发推送；</li>
 *   <li>未注入 CP 投影缓存时，{@code cpRev} 通过 {@link LongSupplier} 注入（M1 固定返回 0）；</li>
 *   <li>订阅者 offer 抛出的异常被隔离，不影响同服务其他订阅者或其他服务的推送。</li>
 * </ul>
 */
public final class PushDispatcher implements ServiceChangeListener {
    /** AP 状态机门面：监听变更、捕获内部快照。 */
    private final ApEngine engine;
    /** 订阅连接注册表：按服务扇出。 */
    private final SubscriptionRegistry registry;
    /** 注入时钟：合并窗口与扫描周期判定全部走它，禁止直接读系统时钟。 */
    private final Clock clock;
    /** 全局配置（合并窗口、扫描周期）。 */
    private final RegistryConfig config;
    /** 脏标记合并器：窗口内同服务多次 apRev 推进合并为一条待推送记录。 */
    private final DirtyCoalescer<ServiceKey> coalescer;
    /** CP 版本来源：M1 固定 0；M2 接入 Raft appliedIndex。 */
    private final LongSupplier cpRevSupplier;
    /** CP 投影缓存：注入后启用 AP+CP 合并视图与 CP 变更驱动推送；可为 null（M1 纯 AP 模式）。 */
    private final CpProjectionCache cpProjectionCache;
    /** 可选指标注册表；null 表示不采集推送指标。 */
    private final MetricsRegistry metrics;
    /** CP 投影变更监听器；仅在注入缓存并启动后非空，用于 stop() 时解绑。 */
    private CpViewListener cpViewListener;
    /** 是否已启动（注册监听器 + 启动定时扫描），保证幂等。 */
    private final AtomicBoolean started = new AtomicBoolean(false);
    /** 定时扫描调度器；未启动时为 null。 */
    private ScheduledExecutorService scheduler;

    /**
     * 使用默认 CP 版本来源（固定 0）构造推送分发引擎。
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config) {
        this(engine, registry, clock, config, zeroCpRevSupplier(), null, null);
    }

    /**
     * 使用默认 CP 版本来源并接入指标注册表构造推送分发引擎。
     *
     * @param engine   AP 状态机门面
     * @param registry 订阅连接注册表
     * @param clock    注入时钟
     * @param config   全局配置
     * @param metrics  节点级指标注册表，可为 null
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          MetricsRegistry metrics) {
        this(engine, registry, clock, config, zeroCpRevSupplier(), null, metrics);
    }

    /**
     * 构造推送分发引擎。
     *
     * @param engine        AP 状态机门面
     * @param registry      订阅连接注册表
     * @param clock         注入时钟
     * @param config        全局配置
     * @param cpRevSupplier CP 版本来源（不能为空；M1 传固定 0）
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          LongSupplier cpRevSupplier) {
        this(engine, registry, clock, config, cpRevSupplier, null, null);
    }

    /**
     * 构造启用 CP 合并视图的推送分发引擎。
     *
     * @param engine           AP 状态机门面
     * @param registry         订阅连接注册表
     * @param clock            注入时钟
     * @param config           全局配置
     * @param cpProjectionCache CP 投影缓存（非空：启用 AP+CP 合并视图，并按服务 CP 投影取 cpRev）
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          CpProjectionCache cpProjectionCache) {
        this(engine, registry, clock, config, zeroCpRevSupplier(), cpProjectionCache, null);
    }

    /**
     * 构造启用 CP 合并视图并接入指标注册表的推送分发引擎。
     *
     * @param engine           AP 状态机门面
     * @param registry         订阅连接注册表
     * @param clock            注入时钟
     * @param config           全局配置
     * @param cpProjectionCache CP 投影缓存，可为 null
     * @param metrics          节点级指标注册表，可为 null
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          CpProjectionCache cpProjectionCache, MetricsRegistry metrics) {
        this(engine, registry, clock, config, zeroCpRevSupplier(), cpProjectionCache, metrics);
    }

    /**
     * 全量构造推送分发引擎。
     *
     * @param engine           AP 状态机门面
     * @param registry         订阅连接注册表
     * @param clock            注入时钟
     * @param config           全局配置
     * @param cpRevSupplier    CP 版本来源（未注入 CP 投影缓存时生效，不能为空）
     * @param cpProjectionCache CP 投影缓存，可为 null（null 时退化为仅 AP 投影 + cpRevSupplier）
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          LongSupplier cpRevSupplier, CpProjectionCache cpProjectionCache) {
        this(engine, registry, clock, config, cpRevSupplier, cpProjectionCache, null);
    }

    /**
     * 全量构造并接入指标注册表。
     *
     * @param engine            AP 状态机门面
     * @param registry          订阅连接注册表
     * @param clock             注入时钟
     * @param config            全局配置
     * @param cpRevSupplier     CP 版本来源
     * @param cpProjectionCache CP 投影缓存，可为 null
     * @param metrics           节点级指标注册表，可为 null
     */
    public PushDispatcher(ApEngine engine, SubscriptionRegistry registry, Clock clock, RegistryConfig config,
                          LongSupplier cpRevSupplier, CpProjectionCache cpProjectionCache, MetricsRegistry metrics) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.config = Objects.requireNonNull(config, "config");
        this.cpRevSupplier = Objects.requireNonNull(cpRevSupplier, "cpRevSupplier");
        this.cpProjectionCache = cpProjectionCache;
        this.metrics = metrics;
        this.coalescer = new DirtyCoalescer<ServiceKey>(config.pushCoalesceWindowMs());
    }

    /** 固定返回 0 的 CP 版本来源（未接入 CP 时使用）。 */
    private static LongSupplier zeroCpRevSupplier() {
        return new LongSupplier() {
            @Override
            public long getAsLong() {
                return 0L;
            }
        };
    }

    /**
     * 启动推送分发：注册 AP 变更监听器并按扫描周期定时 flush。幂等，重复调用无效果。
     * 未启动前仍可手动调用 {@link #flushDue()}（供测试或嵌入式装配使用）。
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        engine.addServiceChangeListener(this);
        if (cpProjectionCache != null) {
            // CP 投影变化监听：回调运行在 Raft apply 线程，只做受影响服务的脏标记（O(1)），绝不装配/发送。
            cpViewListener = new CpViewListener() {
                @Override
                public void onCpViewChanged(CpViewChange change) {
                    onCpViewChangedForPush(change);
                }
            };
            cpProjectionCache.addListener(cpViewListener);
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(new ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "weaver-push-coalesce");
                // 守护线程：不阻止 JVM 退出；服务端进程由显式 stop() 管理生命周期。
                t.setDaemon(true);
                return t;
            }
        });
        long interval = config.pushFlushIntervalMs();
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                try {
                    flushDue();
                } catch (RuntimeException ignored) {
                    // 调度任务异常隔离：单次 flush 失败不能让周期任务被取消，下一次继续。
                }
            }
        }, interval, interval, TimeUnit.MILLISECONDS);
    }

    /** 停止推送分发：移除监听器并关闭调度器；幂等。 */
    public void stop() {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        engine.removeServiceChangeListener(this);
        if (cpProjectionCache != null && cpViewListener != null) {
            cpProjectionCache.removeListener(cpViewListener);
            cpViewListener = null;
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    /**
     * AP 变更回调实现：只写脏标记，不装配快照、不做任何网络发送。
     * 连续变更在合并窗口内合并为一条待推送条目。
     */
    @Override
    public void onServiceChanged(ServiceKey serviceKey, long apRev) {
        long cpRev = currentCpRev(serviceKey);
        coalescer.mark(serviceKey, apRev, cpRev, clock.currentTimeMillis());
    }

    /**
     * CP 投影变化回调：仅对“有订阅者的受影响服务”标记脏，保证无关服务 CP 写不产生任何推送开销。
     *
     * @param change CP 投影变更事件（含受影响服务与最新视图状态）
     */
    private void onCpViewChangedForPush(CpViewChange change) {
        long now = clock.currentTimeMillis();
        for (CpServiceKey cpKey : change.affectedServices()) {
            ServiceKey apKey = CpServiceKeyAdapter.toApKey(cpKey);
            if (registry.subscribersOf(apKey).isEmpty()) {
                continue;
            }
            long cpRev = change.state().projection(cpKey).cpRev();
            coalescer.mark(apKey, engine.apRev(apKey), cpRev, now);
        }
    }

    /**
     * 手动标记某服务待推送（用于订阅首帧之外的主动触发或测试）；语义与变更回调一致。
     */
    public void markDirty(ServiceKey serviceKey, long apRev, long cpRev) {
        coalescer.mark(serviceKey, apRev, cpRev, clock.currentTimeMillis());
    }

    /**
     * 扫描并分发所有到期条目：对每个到期的服务装配一次最新完整快照，扇出给该服务全部订阅者。
     * <p>
     * 返回本次成功 offer 的订阅者次数（抛异常被隔离的订阅者不计入），便于测试与指标埋点。
     */
    public int flushDue() {
        long now = clock.currentTimeMillis();
        List<DirtyEntry<ServiceKey>> due = coalescer.drainDue(now);
        int delivered = 0;
        for (DirtyEntry<ServiceKey> entry : due) {
            ServiceKey serviceKey = entry.key();
            List<PushSubscriber> subscribers = registry.subscribersOf(serviceKey);
            if (subscribers.isEmpty()) {
                // 无订阅者时跳过快照装配，避免无效 CPU/内存开销。
                continue;
            }
            int serviceDelivered = 0;
            // 按 cluster 过滤条件分组：同一过滤条件的订阅者共享一次快照装配。
            TreeMap<String, List<PushSubscriber>> byFilter = new TreeMap<String, List<PushSubscriber>>();
            for (PushSubscriber subscriber : subscribers) {
                String filter = subscriber.clusterFilter() == null ? "" : subscriber.clusterFilter();
                List<PushSubscriber> group = byFilter.get(filter);
                if (group == null) {
                    group = new ArrayList<PushSubscriber>();
                    byFilter.put(filter, group);
                }
                group.add(subscriber);
            }
            for (Map.Entry<String, List<PushSubscriber>> group : byFilter.entrySet()) {
                ClientServiceSnapshot snapshot = snapshotFor(serviceKey, group.getKey());
                for (PushSubscriber subscriber : group.getValue()) {
                    try {
                        subscriber.offer(snapshot);
                        delivered++;
                        serviceDelivered++;
                    } catch (RuntimeException ignored) {
                        // 单个订阅者故障隔离：继续向其他订阅者分发。
                    }
                }
            }
            if (metrics != null && serviceDelivered > 0) {
                // 推送指标：快照投递按订阅者计数；延迟按“脏标记首次记录 → 合并窗口到期成功投递”累计。
                metrics.counter(MetricNames.PUSH_SNAPSHOT_TOTAL).add(serviceDelivered);
                long markedAtMs = Math.max(0L, entry.dueAtMs() - config.pushCoalesceWindowMs());
                metrics.counter(MetricNames.PUSH_DELIVERY_LATENCY).add(Math.max(0L, now - markedAtMs));
            }
        }
        return delivered;
    }

    /**
     * 按当前状态即时装配指定服务的客户端完整快照（O(1) 内部快照引用 + 投影）。
     * 用于订阅首帧基线或主动快照拉取；不受合并窗口影响。
     *
     * @param serviceKey 服务键
     * @return 当前客户端可见完整快照
     */
    public ClientServiceSnapshot snapshotFor(ServiceKey serviceKey) {
        return snapshotFor(serviceKey, "");
    }

    /**
     * 按集群过滤条件即时装配指定服务的客户端完整快照。
     *
     * @param serviceKey    服务键
     * @param clusterFilter 集群过滤条件；空串表示全部集群
     * @return 当前客户端可见完整快照（摘要按过滤后的实例列表计算）
     */
    public ClientServiceSnapshot snapshotFor(ServiceKey serviceKey, String clusterFilter) {
        InternalApSnapshot internal = engine.captureInternalSnapshot(serviceKey);
        String filter = clusterFilter == null ? "" : clusterFilter;
        if (cpProjectionCache != null) {
            // 读取当前不可变 CP 视图状态中的该服务投影：合并持久实例、策略，并以该服务 cpRev 作为二元组分量。
            CpServiceProjection projection = CpServiceKeyAdapter.lookup(cpProjectionCache.state(), serviceKey);
            return ClientSnapshotAssembler.assemble(internal, projection.cpRev(), projection, filter);
        }
        return ClientSnapshotAssembler.assemble(internal, cpRevSupplier.getAsLong(), null, filter);
    }

    /** 读取某服务当前 CP 版本：有 CP 投影缓存时按服务投影取，否则走注入的全局来源。 */
    private long currentCpRev(ServiceKey serviceKey) {
        if (cpProjectionCache != null) {
            return CpServiceKeyAdapter.lookup(cpProjectionCache.state(), serviceKey).cpRev();
        }
        return cpRevSupplier.getAsLong();
    }

    /** 当前等待合并窗口到期的服务数量，用于监控与测试。 */
    public int pendingServices() {
        return coalescer.pendingCount();
    }
}
