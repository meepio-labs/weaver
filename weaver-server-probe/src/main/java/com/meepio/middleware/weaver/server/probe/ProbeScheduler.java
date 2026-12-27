package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.bridge.CpServiceKeyAdapter;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * 主动健康探测调度器：按 rendezvous hash 指派探测节点，对负责的目标执行 TCP/HTTP 探测，
 * 并通过成功/失败阈值防抖后把健康翻转写入 AP 健康 overlay。
 *
 * <p>执行流程（一次 {@link #scanOnce(long)}）：</p>
 * <ol>
 *   <li>采集候选目标：AP 账本存活实例 +（启用 CP 时）CP 持久实例投影，按实例键稳定排序；</li>
 *   <li>解析服务级探测策略：从 CP 视图读取 {@code ServiceProbePolicy}，{@code enabled=false} 的服务跳过探测；
 *       已启用策略覆盖探测类型/路径/端口/gRPC 服务名/间隔/超时/阈值，未配置策略的服务沿用全局默认参数；</li>
 *   <li>读取当前 ALIVE 节点集合，使用 {@link RendezvousHash} 独立计算每个目标的负责探测节点；</li>
 *   <li>只对本节点负责且到达探测时间的未在途目标提交探测任务（受最大并发数约束）；</li>
 *   <li>探测线程调用 {@link ProbeTransport}，结果回到调度器后累计连续成功/失败次数；</li>
 *   <li>达到成功阈值 → 尝试写 {@code HEALTHY}；达到失败阈值 → 尝试写 {@code UNHEALTHY}；</li>
 *   <li>只有 {@link ApEngine#probeHealth} 返回 true 才表示真实翻转并产生健康事件；
 *       稳定状态重复探测不产生事件，只累计 stable-dropped 指标；</li>
 *   <li>失败后按连续失败次数做指数退避（不超过配置上限），成功与失败间隔均加入抖动。</li>
 * </ol>
 *
 * <p>接管与异常语义（对齐设计 §8.6）：</p>
 * <ul>
 *   <li>负责节点变化导致本节点接管时只记录 takeover 指标并尽快探测，接管本身不产生健康翻转；</li>
 *   <li>当前没有任何 ALIVE 节点时跳过本轮扫描，保留最后已知健康状态，不批量置 UNHEALTHY；</li>
 *   <li>探测结果返回时实例已删除（AP 墓碑或 CP 投影不存在）则丢弃结果；</li>
 *   <li>所有探测耗时/业务时间判定走注入 {@link Clock}；传输层超时以毫秒参数控制。</li>
 * </ul>
 *
 * <p>线程安全：状态表与在途集合由私有 monitor 保护；探测任务在独立线程池执行，
 * 不占用 AP 分片线程、gRPC 回调线程与推送线程；{@link #stop()} 幂等。</p>
 *
 * @since 0.1.0
 */
public final class ProbeScheduler {
    /** 日志入口。 */
    private static final Logger LOG = LoggerFactory.getLogger(ProbeScheduler.class);
    /** 指数退避最大移位次数（避免溢出并限制退避倍率不超过 2^6=64）。 */
    private static final int MAX_BACKOFF_SHIFT = 6;

    /** 本地 AP 引擎：目标发现与健康 overlay 写入入口。 */
    private final ApEngine engine;
    /** CP 视图状态供应器；未启用 CP 时为 null。 */
    private final Supplier<CpViewState> cpStateSupplier;
    /** ALIVE 探测节点列表供应器（由组合根基于 SWIM 成员视图提供）。 */
    private final Supplier<List<String>> aliveNodesSupplier;
    /** 探测执行器（TCP/HTTP 选择）。 */
    private final ProbeTransport transport;
    /** 探测策略。 */
    private final GlobalProbePolicy policy;
    /** 注入时钟（扫描周期、下次探测时间、结果记录时间）。 */
    private final Clock clock;
    /** 节点级共享指标注册表。 */
    private final MetricsRegistry metrics;
    /** 本节点 ID。 */
    private final String localNodeId;
    /** 探测任务执行线程池。 */
    private final ExecutorService probeExecutor;
    /** 抖动随机数源（测试可注入固定种子或关闭抖动）。 */
    private final Random random;
    /** 状态锁：保护 {@link #states} 与 {@link #inFlight}。 */
    private final Object lock = new Object();
    /** 目标实例状态表：实例键 → 连续成功/失败计数与下次探测时间。 */
    private final Map<InstanceKey, ProbeState> states = new HashMap<InstanceKey, ProbeState>();
    /** 当前正在探测中的目标集合（防止同目标并发探测）。 */
    private final Set<InstanceKey> inFlight = new HashSet<InstanceKey>();
    /** 扫描调度器：{@link #start()} 后创建。 */
    private volatile ScheduledExecutorService scanScheduler;
    /** 启动幂等开关。 */
    private final AtomicBoolean started = new AtomicBoolean(false);

    /**
     * 生产构造：使用默认固定大小探测线程池与系统随机源。
     *
     * @param engine             本地 AP 引擎，不能为空
     * @param cpStateSupplier    CP 视图状态供应器，可为 null（未启用 CP）
     * @param aliveNodesSupplier ALIVE 节点列表供应器，不能为空
     * @param transport          探测执行器，不能为空
     * @param policy             探测策略，不能为空
     * @param clock              注入时钟，不能为空
     * @param metrics            节点级指标注册表，不能为空
     */
    public ProbeScheduler(ApEngine engine, Supplier<CpViewState> cpStateSupplier,
                          Supplier<List<String>> aliveNodesSupplier, ProbeTransport transport,
                          GlobalProbePolicy policy, Clock clock, MetricsRegistry metrics) {
        this(engine, cpStateSupplier, aliveNodesSupplier, transport, policy, clock, metrics,
                Executors.newFixedThreadPool(policy.maxConcurrent(),
                        new NamedThreadFactory("weaver-probe", true)),
                new Random());
    }

    /**
     * 包内测试构造：允许注入探测线程池与随机源，保证测试确定、无需真实等待。
     *
     * @param engine             本地 AP 引擎，不能为空
     * @param cpStateSupplier    CP 视图状态供应器，可为 null
     * @param aliveNodesSupplier ALIVE 节点列表供应器，不能为空
     * @param transport          探测执行器，不能为空
     * @param policy             探测策略，不能为空
     * @param clock              注入时钟，不能为空
     * @param metrics            节点级指标注册表，不能为空
     * @param probeExecutor      探测任务执行器，不能为空
     * @param random             抖动随机源，不能为空
     */
    ProbeScheduler(ApEngine engine, Supplier<CpViewState> cpStateSupplier,
                   Supplier<List<String>> aliveNodesSupplier, ProbeTransport transport,
                   GlobalProbePolicy policy, Clock clock, MetricsRegistry metrics,
                   ExecutorService probeExecutor, Random random) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.cpStateSupplier = cpStateSupplier;
        this.aliveNodesSupplier = Objects.requireNonNull(aliveNodesSupplier, "aliveNodesSupplier");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.probeExecutor = Objects.requireNonNull(probeExecutor, "probeExecutor");
        this.random = Objects.requireNonNull(random, "random");
        this.localNodeId = engine.localSourceNodeId();
    }

    /** @return 本节点 ID */
    public String localNodeId() {
        return localNodeId;
    }

    /** @return 当前是否已启动扫描调度 */
    public boolean isStarted() {
        return started.get();
    }

    /**
     * 启动探测调度。幂等；策略未启用时直接返回且不创建扫描线程。
     *
     * <p>扫描线程按 {@link GlobalProbePolicy#scanIntervalMs()} 周期调用 {@link #scanOnce(long)}，
     * 任何未捕获异常只记录日志，不终止后续扫描。</p>
     */
    public void start() {
        if (!policy.enabled()) {
            return;
        }
        if (!started.compareAndSet(false, true)) {
            return;
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
                new NamedThreadFactory("weaver-probe-scan", true));
        this.scanScheduler = scheduler;
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                try {
                    scanOnce(clock.currentTimeMillis());
                } catch (RuntimeException failure) {
                    // 单轮扫描失败不能杀死调度线程；记录后等待下一轮。
                    LOG.warn("probe scan cycle failed on node {}", localNodeId, failure);
                }
            }
        }, 0L, policy.scanIntervalMs(), TimeUnit.MILLISECONDS);
        LOG.info("weaver probe scheduler started: nodeId={}, intervalMs={}, timeoutMs={}, concurrency={}",
                localNodeId, policy.intervalMs(), policy.timeoutMs(), policy.maxConcurrent());
    }

    /**
     * 停止探测调度与探测线程池；幂等可重复调用。
     *
     * <p>停止顺序：先停止扫描调度（不再提交新探测）→ 关闭探测线程池（中断在途探测）→ 清理在途集合。
     * 已写入的健康 overlay 保留在 AP 状态中，不回滚。</p>
     */
    public void stop() {
        if (started.compareAndSet(true, false)) {
            ScheduledExecutorService scheduler = scanScheduler;
            scanScheduler = null;
            if (scheduler != null) {
                scheduler.shutdownNow();
            }
        }
        probeExecutor.shutdownNow();
        synchronized (lock) {
            inFlight.clear();
        }
    }

    /**
     * 执行一轮探测扫描（也可供测试/运维受控调用，不依赖调度线程）。
     *
     * <p>执行流程：规范化 ALIVE 节点 → 采集目标 → 计算指派与清理失效状态 → 选择本节点负责且到期的
     * 目标加入在途集合并提交探测任务。所有探测任务在锁外提交，避免直接执行器在锁内回调造成复杂嵌套。</p>
     *
     * @param nowMs 当前时间（注入时钟毫秒）
     * @return 本轮实际提交的探测任务数量
     */
    public int scanOnce(long nowMs) {
        List<String> aliveNodes = aliveNodes();
        if (aliveNodes.isEmpty()) {
            // 无任何 ALIVE 探测节点：保持最后已知健康状态，不误摘实例。
            return 0;
        }
        // 同一轮扫描内固定使用一份不可变 CP 视图，保证目标过滤、策略解析与服务集合口径一致。
        CpViewState cpState = cpStateSupplier == null ? null : cpStateSupplier.get();
        TreeMap<InstanceKey, ProbeCandidate> targets = collectTargets(cpState);
        List<ProbeTask> tasks = new ArrayList<ProbeTask>();
        synchronized (lock) {
            // 清理已不存在目标的历史状态，防止长期运行后状态表无界增长。
            Iterator<InstanceKey> iterator = states.keySet().iterator();
            while (iterator.hasNext()) {
                if (!targets.containsKey(iterator.next())) {
                    iterator.remove();
                }
            }
            for (Map.Entry<InstanceKey, ProbeCandidate> entry : targets.entrySet()) {
                InstanceKey key = entry.getKey();
                ProbeCandidate candidate = entry.getValue();
                String assigned = RendezvousHash.select(key, aliveNodes);
                boolean assignedToLocal = localNodeId.equals(assigned);
                ProbeState state = states.get(key);
                if (state == null) {
                    state = new ProbeState();
                    states.put(key, state);
                }
                // 服务级策略变化（探测方式/间隔/阈值调整）：重置连续计数并让新策略立即生效，
                // 同时在途旧策略结果会在 recordResult 中因 plan 不一致被丢弃，避免跨策略污染防抖状态。
                if (state.plan == null || !state.plan.equals(candidate.plan)) {
                    if (state.plan != null) {
                        state.consecutiveSuccesses = 0;
                        state.consecutiveFailures = 0;
                        state.nextProbeAtMs = 0L;
                    }
                    state.plan = candidate.plan;
                }
                if (!Objects.equals(state.assignedNode, assigned)) {
                    boolean takeover = assignedToLocal && state.assignedNode != null
                            && !localNodeId.equals(state.assignedNode);
                    if (takeover) {
                        // 接管本身不产生健康翻转；重置连续计数并立即安排探测，拿到新结果后再按阈值裁决。
                        metrics.increment(MetricNames.PROBE_TAKEOVER_TOTAL);
                        state.consecutiveSuccesses = 0;
                        state.consecutiveFailures = 0;
                    }
                    state.assignedNode = assigned;
                    if (assignedToLocal) {
                        metrics.increment(MetricNames.PROBE_ASSIGNED);
                        state.nextProbeAtMs = 0L;
                    }
                }
                if (!assignedToLocal) {
                    continue;
                }
                if (state.nextProbeAtMs > nowMs) {
                    continue;
                }
                if (inFlight.contains(key)) {
                    // 上一轮探测尚未返回：跳过重复提交并累计指标。
                    metrics.increment(MetricNames.PROBE_DUPLICATE_IGNORED_TOTAL);
                    continue;
                }
                if (inFlight.size() >= policy.maxConcurrent()) {
                    // 并发已满：跳过该目标（其余目标仍完成指派与接管状态更新），留到下一轮扫描提交。
                    continue;
                }
                inFlight.add(key);
                tasks.add(new ProbeTask(key, candidate.target, candidate.plan));
            }
        }
        for (final ProbeTask task : tasks) {
            try {
                probeExecutor.execute(new Runnable() {
                    @Override
                    public void run() {
                        executeProbe(task);
                    }
                });
            } catch (RuntimeException rejected) {
                // 线程池已关闭或拒绝任务：解除在途标记，等待后续恢复。
                synchronized (lock) {
                    inFlight.remove(task.key);
                }
                LOG.debug("probe task rejected for {}: {}", task.key, rejected.getMessage());
            }
        }
        return tasks.size();
    }

    /** 执行单个探测任务并把结果交给状态机；异常统一转为失败结果。 */
    private void executeProbe(ProbeTask task) {
        ProbeResult result;
        try {
            result = transport.probe(task.target, task.plan.timeoutMs());
            if (result == null) {
                result = ProbeResult.failure(0L, "probe transport returned null");
            }
        } catch (RuntimeException failure) {
            result = ProbeResult.failure(0L, failure.getClass().getSimpleName() + ": " + failure.getMessage());
        }
        recordResult(task, result, clock.currentTimeMillis());
    }

    /**
     * 记录一次探测结果：更新连续计数、按阈值尝试健康翻转、计算下次探测时间并解除在途标记。
     *
     * @param task   探测任务（携带目标实例键与本次生效的探测策略）
     * @param result 探测结果
     * @param nowMs  结果返回时间（注入时钟毫秒）
     */
    private void recordResult(ProbeTask task, ProbeResult result, long nowMs) {
        InstanceKey key = task.key;
        ProbePlan plan = task.plan;
        synchronized (lock) {
            try {
                ProbeState state = states.get(key);
                if (state == null || !localNodeId.equals(state.assignedNode)
                        || state.plan == null || !state.plan.equals(plan)) {
                    // 目标已消失、本节点已不再负责或探测策略已变更：丢弃在途旧结果。
                    return;
                }
                metrics.counter(MetricNames.PROBE_LATENCY).add(Math.max(0L, result.latencyMs()));
                int failuresForBackoff;
                if (result.success()) {
                    metrics.increment(MetricNames.PROBE_SUCCESS_TOTAL);
                    state.consecutiveSuccesses++;
                    state.consecutiveFailures = 0;
                    failuresForBackoff = 0;
                    if (state.consecutiveSuccesses >= plan.successThreshold()) {
                        state.consecutiveSuccesses = 0;
                        applyHealthLocked(key, HealthStatus.HEALTHY);
                    }
                } else {
                    metrics.increment(MetricNames.PROBE_FAILURE_TOTAL);
                    state.consecutiveFailures++;
                    state.consecutiveSuccesses = 0;
                    failuresForBackoff = state.consecutiveFailures;
                    if (state.consecutiveFailures >= plan.failureThreshold()) {
                        state.consecutiveFailures = 0;
                        applyHealthLocked(key, HealthStatus.UNHEALTHY);
                    }
                }
                long delay = result.success() ? successDelayMs(plan.intervalMs())
                        : failureDelayMs(plan.intervalMs(), failuresForBackoff);
                state.nextProbeAtMs = nowMs + Math.max(1L, delay);
            } finally {
                inFlight.remove(key);
            }
        }
    }

    /**
     * 在持有状态锁的前提下把探测状态写入 AP：实例已删除则丢弃，未翻转只累计 stable-dropped。
     *
     * @param key    目标实例键
     * @param status 达到阈值后的目标健康状态
     */
    private void applyHealthLocked(InstanceKey key, HealthStatus status) {
        if (!instanceExists(key)) {
            // 探测结果与实例删除并发：目标已不存在则丢弃结果，不创建陈旧健康记录。
            return;
        }
        boolean flipped = engine.probeHealth(key.serviceKey(), key, status);
        if (flipped) {
            metrics.increment(MetricNames.HEALTH_FLIP_TOTAL);
        } else {
            // 稳定状态重复探测不产生健康事件，单独计入 stable-dropped（可从 health_flip 区分）。
            metrics.increment(MetricNames.PROBE_STABLE_DROPPED_TOTAL);
        }
    }

    /**
     * 判断实例当前是否存在且存活：AP 记录优先，AP 无记录时检查 CP 持久实例投影。
     *
     * @param key 实例键
     * @return 存在且非墓碑返回 true
     */
    private boolean instanceExists(InstanceKey key) {
        InstanceRecord record = engine.record(key);
        if (record != null) {
            return !record.deleted();
        }
        if (cpStateSupplier == null) {
            return false;
        }
        CpViewState state = cpStateSupplier.get();
        if (state == null) {
            return false;
        }
        // lookup 未命中返回空投影（非 null），迭代持久实例匹配 host:port 即可。
        CpServiceProjection projection = CpServiceKeyAdapter.lookup(state, key.serviceKey());
        if (projection == null) {
            return false;
        }
        for (PersistentInstance instance : projection.persistentInstances().values()) {
            if (instance.key().host().equals(key.host()) && instance.key().port() == key.port()) {
                return true;
            }
        }
        return false;
    }

    /**
     * 采集当前所有可探测目标并解析每个服务生效的探测策略：
     * AP 存活记录 + CP 持久实例（同端点合并元数据，CP 字段优先）→ 按服务级 CP 策略过滤与覆盖。
     *
     * <p>策略优先级与语义：</p>
     * <ul>
     *   <li>CP 存在服务级探测策略且 {@code enabled=false}：该服务全部目标跳过探测（不产生探测、
     *       不更新健康状态，历史探测状态在扫描时被清理）；</li>
     *   <li>CP 存在服务级探测策略且 {@code enabled=true}：使用策略中的类型/路径/端口/gRPC 服务名/
     *       间隔/超时/成功失败阈值覆盖全局默认值；</li>
     *   <li>未配置服务级策略（或未启用 CP）：沿用全局 {@link GlobalProbePolicy} 与实例元数据（保持原有行为）。</li>
     * </ul>
     *
     * @param cpState 本轮扫描使用的不可变 CP 视图状态，可为 null（未启用 CP）
     * @return 按实例键稳定排序的探测候选集合
     */
    private TreeMap<InstanceKey, ProbeCandidate> collectTargets(CpViewState cpState) {
        // 第一步：把 AP 临时实例与 CP 持久实例合并成统一探测目标（同一 host:port 只保留一份）。
        TreeMap<InstanceKey, ProbeTarget> mergedTargets = new TreeMap<InstanceKey, ProbeTarget>();
        for (ServiceKey serviceKey : engine.serviceKeys()) {
            InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);
            for (InstanceRecord record : snapshot.records().values()) {
                if (record.deleted()) {
                    continue;
                }
                if (record.key().host().isEmpty() || record.key().port() <= 0) {
                    continue;
                }
                mergedTargets.put(record.key(),
                        new ProbeTarget(record.key(), record.protocol(), record.metadata()));
            }
        }
        if (cpState != null) {
            for (Map.Entry<CpServiceKey, CpServiceProjection> serviceEntry : cpState.services().entrySet()) {
                ServiceKey apKey = CpServiceKeyAdapter.toApKey(serviceEntry.getKey());
                for (PersistentInstance cpInstance : serviceEntry.getValue().persistentInstances().values()) {
                    InstanceKey key = InstanceKey.of(apKey, cpInstance.key().host(), cpInstance.key().port());
                    ProbeTarget cpTarget = new ProbeTarget(key, cpInstance.protocol(), cpInstance.metadata());
                    ProbeTarget existing = mergedTargets.get(key);
                    if (existing == null) {
                        mergedTargets.put(key, cpTarget);
                    } else {
                        // CP 协议非空优先覆盖 AP，元数据合并后 CP 字段覆盖 AP（与客户端合并视图口径一致）。
                        TreeMap<String, String> merged = new TreeMap<String, String>(existing.metadata());
                        merged.putAll(cpTarget.metadata());
                        String protocol = cpTarget.protocol().isEmpty() ? existing.protocol()
                                : cpTarget.protocol();
                        mergedTargets.put(key, new ProbeTarget(key, protocol, merged));
                    }
                }
            }
        }
        // 第二步：解析服务级探测策略，完成禁用过滤与探测参数覆盖。
        TreeMap<InstanceKey, ProbeCandidate> candidates = new TreeMap<InstanceKey, ProbeCandidate>();
        for (Map.Entry<InstanceKey, ProbeTarget> entry : mergedTargets.entrySet()) {
            ProbeTarget base = entry.getValue();
            ServiceProbePolicy servicePolicy = resolveServiceProbePolicy(cpState, base.serviceKey());
            if (servicePolicy != null && !servicePolicy.enabled()) {
                // CP 明确关闭该服务探测：跳过目标（等同于从候选集移除，相关运行态会在本轮扫描清理）。
                continue;
            }
            if (servicePolicy != null) {
                ProbeTarget effectiveTarget = applyServiceProbePolicy(base, servicePolicy);
                ProbePlan plan = ProbePlan.of(servicePolicy.intervalMs(), servicePolicy.timeoutMs(),
                        servicePolicy.failureThreshold(), servicePolicy.successThreshold());
                candidates.put(entry.getKey(), new ProbeCandidate(effectiveTarget, plan));
            } else {
                ProbePlan plan = ProbePlan.of(policy.intervalMs(), policy.timeoutMs(),
                        policy.failureThreshold(), policy.successThreshold());
                candidates.put(entry.getKey(), new ProbeCandidate(base, plan));
            }
        }
        return candidates;
    }

    /**
     * 查找 AP 服务对应的 CP 服务级探测策略。
     *
     * <p>匹配口径与 {@link CpServiceKeyAdapter#lookup} 保持一致：先按 AP cluster 精确匹配，
     * AP 默认集群 {@code "default"} 未命中时回退 CP 默认空 cluster 策略。</p>
     *
     * @param cpState CP 不可变视图状态，可为 null
     * @param apKey   AP 服务键，不能为空
     * @return 服务级探测策略；未配置或未启用 CP 时返回 null
     */
    private static ServiceProbePolicy resolveServiceProbePolicy(CpViewState cpState, ServiceKey apKey) {
        if (cpState == null) {
            return null;
        }
        ServiceProbePolicy exact = cpState.probePolicies().get(
                CpServiceKey.of(apKey.namespace(), apKey.serviceName(), apKey.cluster()));
        if (exact != null) {
            return exact;
        }
        if ("default".equals(apKey.cluster())) {
            return cpState.probePolicies().get(CpServiceKey.of(apKey.namespace(), apKey.serviceName(), ""));
        }
        return null;
    }

    /**
     * 把服务级探测策略应用到探测目标元数据上：策略字段优先于实例元数据。
     *
     * <p>覆盖项：探测类型、HTTP 路径、覆盖端口（策略为 0 时清除元数据覆盖，回退实例端口）、
     * gRPC 健康检查服务名（策略为空串时清除元数据覆盖，使用整体健康检查）。</p>
     *
     * @param base  原始合并目标，不能为空
     * @param probe 服务级探测策略，不能为空
     * @return 应用策略后的新探测目标（实例键不变）
     */
    private static ProbeTarget applyServiceProbePolicy(ProbeTarget base, ServiceProbePolicy probe) {
        TreeMap<String, String> metadata = new TreeMap<String, String>(base.metadata());
        metadata.put(ProbeTarget.METADATA_PROBE_TYPE, probe.probeType());
        metadata.put(ProbeTarget.METADATA_PROBE_PATH, probe.path());
        if (probe.port() > 0) {
            metadata.put(ProbeTarget.METADATA_PROBE_PORT, Integer.toString(probe.port()));
        } else {
            metadata.remove(ProbeTarget.METADATA_PROBE_PORT);
        }
        if (probe.grpcService().isEmpty()) {
            metadata.remove(ProbeTarget.METADATA_PROBE_GRPC_SERVICE);
        } else {
            metadata.put(ProbeTarget.METADATA_PROBE_GRPC_SERVICE, probe.grpcService());
        }
        return new ProbeTarget(base.key(), base.protocol(), metadata);
    }

    /** 读取并规范化 ALIVE 节点列表（过滤空值并去重排序）。 */
    private List<String> aliveNodes() {
        List<String> raw = aliveNodesSupplier.get();
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }
        TreeSet<String> normalized = new TreeSet<String>();
        for (String node : raw) {
            if (node != null && !node.trim().isEmpty()) {
                normalized.add(node);
            }
        }
        return normalized.isEmpty() ? Collections.<String>emptyList()
                : Collections.unmodifiableList(new ArrayList<String>(normalized));
    }

    /**
     * 成功探测后的下次间隔：使用本次生效策略的基础间隔 + 抖动；退避上限不低于基础间隔。
     *
     * @param intervalMs 本次探测生效的基础间隔（毫秒）
     * @return 下次探测延迟（毫秒，>=1）
     */
    private long successDelayMs(long intervalMs) {
        long delay = withJitter(intervalMs);
        // 服务级策略可配置大于全局 backoffMax 的探测间隔，此时间隔优先，不允许被全局上限截短。
        long max = Math.max(policy.backoffMaxMs(), intervalMs);
        return Math.max(1L, Math.min(max, delay));
    }

    /**
     * 失败探测后的下次间隔：按连续失败次数做指数退避（最大 64 倍）并受退避上限约束。
     *
     * @param intervalMs 本次探测生效的基础间隔（毫秒）
     * @param failures   当前连续失败次数（>=1）
     * @return 下次探测延迟（毫秒，>=1）
     */
    private long failureDelayMs(long intervalMs, int failures) {
        int exponent = Math.min(MAX_BACKOFF_SHIFT, Math.max(0, failures - 1));
        long multiplier = 1L << exponent;
        // 退避上限同样不得低于策略基础间隔，保证服务级 interval 语义不被全局退避上限压缩。
        long max = Math.max(policy.backoffMaxMs(), intervalMs);
        long base;
        if (intervalMs > max / multiplier) {
            base = max;
        } else {
            base = Math.min(max, intervalMs * multiplier);
        }
        long delay = withJitter(base);
        return Math.max(1L, Math.min(max, delay));
    }

    /** 对给定基础延迟加入 [-jitterPercent, +jitterPercent] 抖动；抖动为 0 时原样返回。 */
    private long withJitter(long baseMs) {
        int percent = policy.jitterPercent();
        if (percent <= 0 || baseMs <= 1L) {
            return Math.max(1L, baseMs);
        }
        double ratio = (random.nextDouble() * 2.0d - 1.0d) * (percent / 100.0d);
        long jittered = baseMs + Math.round(baseMs * ratio);
        return Math.max(1L, jittered);
    }

    /** 单个目标的探测运行态（仅在持有 {@link #lock} 时访问）。 */
    private static final class ProbeState {
        /** 当前负责探测节点 ID；null 表示尚未指派。 */
        private String assignedNode;
        /** 最近一次扫描解析出的生效探测计划；用于识别策略变更并丢弃旧在途结果。 */
        private ProbePlan plan;
        /** 下次允许探测的时间（注入时钟毫秒）；0 表示立即探测。 */
        private long nextProbeAtMs;
        /** 连续成功次数。 */
        private int consecutiveSuccesses;
        /** 连续失败次数。 */
        private int consecutiveFailures;
    }

    /** 待提交的探测任务：目标键 + 探测目标。 */
    private static final class ProbeTask {
        /** 目标实例键。 */
        private final InstanceKey key;
        /** 探测目标（主机/端口/协议/元数据）。 */
        private final ProbeTarget target;
        /** 本次探测生效的策略快照（间隔/超时/成功失败阈值）。 */
        private final ProbePlan plan;

        private ProbeTask(InstanceKey key, ProbeTarget target, ProbePlan plan) {
            this.key = key;
            this.target = target;
            this.plan = plan;
        }
    }

    /** 单个目标的探测候选：实际探测目标 + 本次扫描生效的探测计划。 */
    private static final class ProbeCandidate {
        /** 应用服务级策略后的实际探测目标。 */
        private final ProbeTarget target;
        /** 本次扫描生效的探测参数。 */
        private final ProbePlan plan;

        private ProbeCandidate(ProbeTarget target, ProbePlan plan) {
            this.target = target;
            this.plan = plan;
        }
    }

    /** 单目标生效探测计划（不可变）：由全局默认策略或 CP 服务级策略解析而来。 */
    private static final class ProbePlan {
        /** 探测基础间隔（毫秒）。 */
        private final long intervalMs;
        /** 单次探测超时（毫秒）。 */
        private final long timeoutMs;
        /** 连续失败阈值。 */
        private final int failureThreshold;
        /** 连续成功阈值。 */
        private final int successThreshold;

        private ProbePlan(long intervalMs, long timeoutMs, int failureThreshold, int successThreshold) {
            this.intervalMs = intervalMs;
            this.timeoutMs = timeoutMs;
            this.failureThreshold = failureThreshold;
            this.successThreshold = successThreshold;
        }

        private static ProbePlan of(long intervalMs, long timeoutMs, int failureThreshold, int successThreshold) {
            return new ProbePlan(intervalMs, timeoutMs, failureThreshold, successThreshold);
        }

        private long intervalMs() {
            return intervalMs;
        }

        private long timeoutMs() {
            return timeoutMs;
        }

        private int failureThreshold() {
            return failureThreshold;
        }

        private int successThreshold() {
            return successThreshold;
        }

        /** 按全部字段判断计划是否一致（值相等，保证跨扫描比较稳定）。 */
        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ProbePlan)) {
                return false;
            }
            ProbePlan that = (ProbePlan) o;
            return intervalMs == that.intervalMs && timeoutMs == that.timeoutMs
                    && failureThreshold == that.failureThreshold && successThreshold == that.successThreshold;
        }

        /** 与 {@link #equals(Object)} 一致的哈希码。 */
        @Override
        public int hashCode() {
            return Objects.hash(intervalMs, timeoutMs, failureThreshold, successThreshold);
        }
    }
}
