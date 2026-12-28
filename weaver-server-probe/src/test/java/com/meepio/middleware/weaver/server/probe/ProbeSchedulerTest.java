package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 主动健康探测调度单测：覆盖 rendezvous hash 指派、成功/失败阈值防抖、稳定态不产生事件、
 * 指数退避、并发在途去重、接管计数、无 ALIVE 节点保持状态、CP-only 持久实例探测与删除竞态丢弃。
 *
 * <p>全部使用 {@link ManualClock}、同步直接执行器与可编程传输器，不依赖真实时间等待与网络。</p>
 */
class ProbeSchedulerTest {
    /** 固定起始时间。 */
    private static final long START_MS = 1_000_000L;
    /** 测试服务键。 */
    private static final ServiceKey ORDERS = ServiceKey.of("ns", "default", "orders");

    /** 本用例虚拟时钟。 */
    private final ManualClock clock = new ManualClock(START_MS);
    /** 本用例 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 7L, RegistryConfig.defaults(), clock, null);
    /** 本用例指标注册表。 */
    private final MetricsRegistry metrics = new MetricsRegistry();

    /** Rendezvous hash：同一输入确定性选择、空候选返回 null、单节点必选该节点。 */
    @Test
    void rendezvousHashSelectsDeterministicallyAmongAliveNodes() {
        InstanceKey key = InstanceKey.of(ORDERS, "10.0.0.1", 8080);
        List<String> nodes = Arrays.asList("node-a", "node-b", "node-c");

        String first = RendezvousHash.select(key, nodes);
        String second = RendezvousHash.select(key, nodes);
        assertThat(first).isNotNull().isEqualTo(second);
        assertThat(nodes).contains(first);
        assertThat(RendezvousHash.select(key, Collections.<String>emptyList())).isNull();
        assertThat(RendezvousHash.select(key, null)).isNull();
        assertThat(RendezvousHash.select(key, Collections.singletonList("node-z"))).isEqualTo("node-z");
        // 列表顺序不影响选择结果。
        assertThat(RendezvousHash.select(key, Arrays.asList("node-c", "node-a", "node-b"))).isEqualTo(first);
    }

    /** 成功次数达到阈值才把 UNHEALTHY 翻回 HEALTHY；稳定态重复探测只累计 stable-dropped。 */
    @Test
    void successThresholdFlipsHealthAndStableProbeDoesNotGenerateEvents() {
        InstanceKey key = registerInstance("10.0.0.1", 8080, Collections.<String, String>emptyMap());
        // 先人为置为 UNHEALTHY，便于验证阈值满足后真实翻转回 HEALTHY。
        assertThat(engine.probeHealth(ORDERS, key, HealthStatus.UNHEALTHY)).isTrue();
        long apRevBefore = engine.apRev(ORDERS);

        FakeTransport transport = new FakeTransport(ProbeResult.success(15L));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 2, 2),
                new DirectExecutorService(), singletonAlive("node-a"), null);

        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        assertThat(transport.calls).isEqualTo(1);
        assertThat(transport.lastTimeoutMs).isEqualTo(500L);
        // 第 1 次成功未达阈值：状态不变、不产生事件。
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(engine.apRev(ORDERS)).isEqualTo(apRevBefore);
        assertThat(metrics.value(MetricNames.PROBE_SUCCESS_TOTAL)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.PROBE_LATENCY)).isEqualTo(15L);

        // 未到下次探测时间：不提交探测。
        assertThat(scanAt(scheduler, START_MS + 999L)).isEqualTo(0);
        // 到达 interval=1000ms：第 2 次成功达到阈值，翻转为 HEALTHY。
        assertThat(scanAt(scheduler, START_MS + 1_000L)).isEqualTo(1);
        assertThat(transport.calls).isEqualTo(2);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
        assertThat(engine.apRev(ORDERS)).isEqualTo(apRevBefore + 1L);
        assertThat(metrics.value(MetricNames.HEALTH_FLIP_TOTAL)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.PROBE_STABLE_DROPPED_TOTAL)).isEqualTo(0L);

        // 再连续两轮成功（阈值 2）状态保持 HEALTHY：无新事件，stable-dropped 累计。
        assertThat(scanAt(scheduler, START_MS + 2_000L)).isEqualTo(1); // consecutive=1，不写回
        assertThat(scanAt(scheduler, START_MS + 3_000L)).isEqualTo(1); // 达到阈值，写回 HEALTHY 无翻转
        assertThat(metrics.value(MetricNames.HEALTH_FLIP_TOTAL)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.PROBE_STABLE_DROPPED_TOTAL)).isEqualTo(1L);
        assertThat(engine.apRev(ORDERS)).isEqualTo(apRevBefore + 1L);
        assertThat(transport.calls).isEqualTo(4);
        scheduler.stop();
    }

    /** 连续失败达到阈值判定 UNHEALTHY，并按失败次数指数退避（受上限约束）。 */
    @Test
    void failureThresholdMarksUnhealthyAndBacksOffExponentially() {
        InstanceKey key = registerInstance("10.0.0.2", 8080, Collections.<String, String>emptyMap());
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
        long apRevBefore = engine.apRev(ORDERS);
        FakeTransport transport = new FakeTransport(ProbeResult.failure(20L, "connection refused"));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 2, 2),
                new DirectExecutorService(), singletonAlive("node-a"), null);

        // 第 1 次失败：未达阈值（threshold=2），按 interval=1000ms 安排下次。
        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
        assertThat(scanAt(scheduler, START_MS + 500L)).isEqualTo(0);
        // 第 2 次失败达到阈值：写入 UNHEALTHY 并产生翻转事件；退避按 2 次失败变为 2000ms。
        assertThat(scanAt(scheduler, START_MS + 1_000L)).isEqualTo(1);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(engine.apRev(ORDERS)).isEqualTo(apRevBefore + 1L);
        assertThat(metrics.value(MetricNames.PROBE_FAILURE_TOTAL)).isEqualTo(2L);
        assertThat(metrics.value(MetricNames.HEALTH_FLIP_TOTAL)).isEqualTo(1L);
        assertThat(scanAt(scheduler, START_MS + 2_999L)).isEqualTo(0);
        assertThat(scanAt(scheduler, START_MS + 3_000L)).isEqualTo(1);
        assertThat(transport.calls).isEqualTo(3);
        scheduler.stop();
    }

    /** 在途探测未返回时重复扫描必须跳过并累计 duplicate 指标，避免同目标并发探测风暴。 */
    @Test
    void inFlightProbeIsNotSubmittedTwice() {
        registerInstance("10.0.0.3", 8080, Collections.<String, String>emptyMap());
        QueuedExecutorService queue = new QueuedExecutorService();
        FakeTransport transport = new FakeTransport(ProbeResult.success(5L));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 1, 1), queue,
                singletonAlive("node-a"), null);

        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        assertThat(queue.tasks).hasSize(1);
        // 结果未回写：nextProbeAt 仍为 0，但目标在途 → 第二次扫描跳过并计数。
        assertThat(scanAt(scheduler, START_MS)).isEqualTo(0);
        assertThat(metrics.value(MetricNames.PROBE_DUPLICATE_IGNORED_TOTAL)).isEqualTo(1L);
        assertThat(transport.calls).isEqualTo(0);

        queue.runAll();
        assertThat(transport.calls).isEqualTo(1);
        assertThat(metrics.value(MetricNames.PROBE_STABLE_DROPPED_TOTAL)).isEqualTo(1L);
        scheduler.stop();
    }

    /** 负责节点切换：切走时不探测；切回本节点时记录 takeover 并立即探测，不直接改健康状态。 */
    @Test
    void takeoverByLocalNodeCountsMetricAndProbesImmediately() {
        String host = hostAssignedTo(ORDERS, Arrays.asList("node-a", "node-b"), "node-a");
        InstanceKey key = registerInstance(host, 8080, Collections.<String, String>emptyMap());
        final AtomicReference<List<String>> alive = new AtomicReference<List<String>>(
                Arrays.asList("node-a", "node-b"));
        FakeTransport transport = new FakeTransport(ProbeResult.success(1L));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 1, 1),
                new DirectExecutorService(), new Supplier<List<String>>() {
                    @Override
                    public List<String> get() {
                        return alive.get();
                    }
                }, null);

        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        assertThat(metrics.value(MetricNames.PROBE_ASSIGNED)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.PROBE_TAKEOVER_TOTAL)).isEqualTo(0L);

        // 切到只含 node-b：本节点不再负责，不探测。
        alive.set(Collections.singletonList("node-b"));
        assertThat(scanAt(scheduler, START_MS + 1_000L)).isEqualTo(0);
        assertThat(transport.calls).isEqualTo(1);
        // 切回两节点：本节点接管（之前 assignedNode=node-b），记录 takeover 并立即探测。
        alive.set(Arrays.asList("node-a", "node-b"));
        assertThat(scanAt(scheduler, START_MS + 1_000L)).isEqualTo(1);
        assertThat(metrics.value(MetricNames.PROBE_TAKEOVER_TOTAL)).isEqualTo(1L);
        assertThat(metrics.value(MetricNames.PROBE_ASSIGNED)).isEqualTo(2L);
        assertThat(transport.calls).isEqualTo(2);
        assertThat(engine.record(key)).isNotNull();
        scheduler.stop();
    }

    /** 无 ALIVE 节点时保持最后状态不探测；CP-only 持久实例没有 AP 记录也可写健康 overlay。 */
    @Test
    void noAliveNodesKeepStateAndCpOnlyPersistentInstanceCanBeProbed() {
        CpServiceKey cpService = CpServiceKey.of("ns", "default", "orders");
        CpInstanceKey cpKey = CpInstanceKey.of(cpService, "10.0.0.5", 9090);
        PersistentInstance persistent = PersistentInstance.of(cpKey,
                PersistentInstanceSpec.of("cp-1", true, 10, Collections.<String, String>emptyMap(),
                        "http", "zone-a", "region-a", "1.0.0", "default"), "rv-1", 100L);
        Map<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        instances.put(cpKey, persistent);
        TreeMap<CpServiceKey, CpServiceProjection> services = new TreeMap<CpServiceKey, CpServiceProjection>();
        services.put(cpService, CpServiceProjection.of(cpService, 11L, instances, null, null, null));
        final CpViewState cpState = new CpViewState(11L, services,
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.AclEntry>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy>emptyMap());
        Supplier<CpViewState> cpSupplier = new Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return cpState;
            }
        };
        final AtomicReference<List<String>> alive = new AtomicReference<List<String>>(
                Collections.<String>emptyList());
        FakeTransport transport = new FakeTransport(ProbeResult.failure(2L, "down"));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 1, 1),
                new DirectExecutorService(), new Supplier<List<String>>() {
                    @Override
                    public List<String> get() {
                        return alive.get();
                    }
                }, cpSupplier);

        InstanceKey key = InstanceKey.of(ORDERS, "10.0.0.5", 9090);
        assertThat(engine.record(key)).isNull();
        // 无 ALIVE 节点：不探测、不置 UNHEALTHY，保持默认 HEALTHY。
        assertThat(scanAt(scheduler, START_MS)).isEqualTo(0);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);
        assertThat(engine.serviceKeys()).isEmpty();

        alive.set(Collections.singletonList("node-a"));
        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        // CP-only 持久实例在 AP 无记录，但经由 CP 投影确认存在后写入健康 overlay 并创建 AP 服务状态。
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(engine.record(key)).isNull();
        assertThat(engine.serviceKeys()).containsExactly(ORDERS);
        scheduler.stop();
    }

    /** 墓碑实例不可再被探测写入健康 overlay（删除竞态保护）。 */
    @Test
    void deletedInstanceHealthProbeIsRejectedByApEngine() {
        InstanceKey key = registerInstance("10.0.0.6", 8080, Collections.<String, String>emptyMap());
        long apRevBefore = engine.apRev(ORDERS);
        engine.deregister(engine.sessions().get(0).sessionId(), key);
        long apRevAfterDelete = engine.apRev(ORDERS);
        assertThat(engine.record(key).deleted()).isTrue();

        assertThat(engine.probeHealth(ORDERS, key, HealthStatus.UNHEALTHY)).isFalse();
        assertThat(engine.apRev(ORDERS)).isEqualTo(apRevAfterDelete);
        assertThat(apRevAfterDelete).isGreaterThan(apRevBefore);
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);

        FakeTransport transport = new FakeTransport(ProbeResult.failure(1L, "down"));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 1, 1),
                new DirectExecutorService(), singletonAlive("node-a"), null);
        // 墓碑不会被采集为探测目标。
        assertThat(scanAt(scheduler, START_MS)).isEqualTo(0);
        assertThat(transport.calls).isEqualTo(0);
        scheduler.stop();
    }

    /** 默认探测传输：未知 probe.type 明确失败，不静默降级为 TCP。 */
    @Test
    void defaultTransportRejectsUnknownProbeType() {
        InstanceKey key = InstanceKey.of(ORDERS, "10.0.0.7", 8080);
        ProbeTarget target = new ProbeTarget(key, "http",
                Collections.singletonMap(ProbeTarget.METADATA_PROBE_TYPE, "udp"));
        ProbeResult result = new DefaultProbeTransport().probe(target, 100L);
        assertThat(result.success()).isFalse();
        assertThat(result.detail()).contains("unsupported probe.type");
    }

    /** CP 服务级策略 enabled=false 时跳过该服务探测；切换为 enabled=true 后恢复探测。 */
    @Test
    void cpServiceProbePolicyCanDisableAndReEnableProbing() {
        InstanceKey key = registerInstance("10.0.0.10", 8080, Collections.<String, String>emptyMap());
        CpServiceKey cpService = CpServiceKey.of("ns", "default", "orders");
        final TreeMap<CpServiceKey, ServiceProbePolicy> probePolicies =
                new TreeMap<CpServiceKey, ServiceProbePolicy>();
        probePolicies.put(cpService, ServiceProbePolicy.withDefaults(cpService, false, "tcp", "/", 10L));
        final AtomicReference<CpViewState> cpState = new AtomicReference<CpViewState>(new CpViewState(11L,
                Collections.<CpServiceKey, CpServiceProjection>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.AclEntry>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy>emptyMap(),
                probePolicies));
        Supplier<CpViewState> cpSupplier = new Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return cpState.get();
            }
        };
        FakeTransport transport = new FakeTransport(ProbeResult.success(3L));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 1, 1),
                new DirectExecutorService(), singletonAlive("node-a"), cpSupplier);

        // 策略明确关闭：不提交探测，实例健康状态保持默认 HEALTHY。
        assertThat(scanAt(scheduler, START_MS)).isZero();
        assertThat(transport.calls).isZero();
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.HEALTHY);

        // 策略切换为启用后下一轮扫描立即生效。
        TreeMap<CpServiceKey, ServiceProbePolicy> enabledPolicies =
                new TreeMap<CpServiceKey, ServiceProbePolicy>();
        enabledPolicies.put(cpService, ServiceProbePolicy.withDefaults(cpService, true, "tcp", "/", 20L));
        cpState.set(new CpViewState(12L, Collections.<CpServiceKey, CpServiceProjection>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.AclEntry>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy>emptyMap(),
                enabledPolicies));
        assertThat(scanAt(scheduler, START_MS + 1L)).isEqualTo(1);
        assertThat(transport.calls).isEqualTo(1);
        scheduler.stop();
    }

    /** CP 服务级策略覆盖探测类型/路径/端口/gRPC 服务名/超时/阈值，并优先于实例元数据。 */
    @Test
    void cpServiceProbePolicyOverridesTargetAndThresholds() {
        Map<String, String> metadata = new TreeMap<String, String>();
        metadata.put(ProbeTarget.METADATA_PROBE_TYPE, "tcp");
        metadata.put(ProbeTarget.METADATA_PROBE_PATH, "/old");
        InstanceKey key = registerInstance("10.0.0.11", 8080, metadata);
        CpServiceKey cpService = CpServiceKey.of("ns", "default", "orders");
        TreeMap<CpServiceKey, ServiceProbePolicy> probePolicies =
                new TreeMap<CpServiceKey, ServiceProbePolicy>();
        probePolicies.put(cpService, ServiceProbePolicy.of(cpService, true, "grpc", "/healthz", 9091,
                "orders.Orders", 200L, 80L, 1, 1, 30L));
        final CpViewState cpState = new CpViewState(13L,
                Collections.<CpServiceKey, CpServiceProjection>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.AclEntry>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy>emptyMap(),
                probePolicies);
        Supplier<CpViewState> cpSupplier = new Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return cpState;
            }
        };
        FakeTransport transport = new FakeTransport(ProbeResult.failure(5L, "connection refused"));
        ProbeScheduler scheduler = newScheduler(transport, policy(true, 2, 3),
                new DirectExecutorService(), singletonAlive("node-a"), cpSupplier);

        assertThat(scanAt(scheduler, START_MS)).isEqualTo(1);
        assertThat(transport.lastTimeoutMs).isEqualTo(80L);
        assertThat(transport.lastTarget).isNotNull();
        assertThat(transport.lastTarget.metadata())
                .containsEntry(ProbeTarget.METADATA_PROBE_TYPE, "grpc")
                .containsEntry(ProbeTarget.METADATA_PROBE_PATH, "/healthz")
                .containsEntry(ProbeTarget.METADATA_PROBE_PORT, "9091")
                .containsEntry(ProbeTarget.METADATA_PROBE_GRPC_SERVICE, "orders.Orders");
        assertThat(transport.lastTarget.probePort()).isEqualTo(9091);
        assertThat(transport.lastTarget.grpcService()).isEqualTo("orders.Orders");
        // 策略失败阈值为 1：第一次失败即翻转为 UNHEALTHY。
        assertThat(engine.resolveHealth(key)).isEqualTo(HealthStatus.UNHEALTHY);
        // 策略间隔 200ms：未到期不重复探测，到期后再次提交。
        assertThat(scanAt(scheduler, START_MS + 199L)).isZero();
        assertThat(scanAt(scheduler, START_MS + 200L)).isEqualTo(1);
        scheduler.stop();
    }

    // ------------------------------------------------------------------
    // 夹具与辅助
    // ------------------------------------------------------------------

    /** 注册一个 AP 临时实例并返回实例键。 */
    private InstanceKey registerInstance(String host, int port, Map<String, String> metadata) {
        String sessionId = engine.openSession().sessionId();
        InstanceRegistration registration = InstanceRegistration.of(ORDERS, host, port, metadata,
                "http", "zone-a", "region-a", "1.0.0", "default");
        engine.register(sessionId, registration);
        return InstanceKey.of(ORDERS, host, port);
    }

    /** 构造固定参数策略：interval=1000、timeout=500、concurrency=4、scan=100、backoffMax=5000、jitter=0。 */
    private static GlobalProbePolicy policy(boolean enabled, int successThreshold, int failureThreshold) {
        return new GlobalProbePolicy(enabled, 1_000L, 500L, failureThreshold, successThreshold,
                4, 100L, 5_000L, 0);
    }

    /** 仅包含指定节点的 ALIVE 列表供应器。 */
    private static Supplier<List<String>> singletonAlive(final String nodeId) {
        return new Supplier<List<String>>() {
            @Override
            public List<String> get() {
                return Collections.singletonList(nodeId);
            }
        };
    }

    /** 构造使用包内测试构造器的探测调度器。 */
    private ProbeScheduler newScheduler(ProbeTransport transport, GlobalProbePolicy policy,
                                        AbstractExecutorService executor, Supplier<List<String>> aliveSupplier,
                                        Supplier<CpViewState> cpStateSupplier) {
        return new ProbeScheduler(engine, cpStateSupplier, aliveSupplier, transport, policy, clock, metrics,
                executor, new java.util.Random(1L));
    }

    /** 推进虚拟时钟到指定时刻并执行一轮扫描，保证探测结果回写使用同一逻辑时间。 */
    private int scanAt(ProbeScheduler scheduler, long nowMs) {
        clock.set(nowMs);
        return scheduler.scanOnce(nowMs);
    }

    /** 在有限范围内搜索一个被指定节点选中的 host（用于稳定构造接管场景）。 */
    private static String hostAssignedTo(ServiceKey serviceKey, List<String> nodes, String expectedNode) {
        for (int i = 0; i < 10_000; i++) {
            String host = "10.1." + (i / 250) + "." + (i % 250 + 1);
            InstanceKey candidate = InstanceKey.of(serviceKey, host, 8080);
            if (expectedNode.equals(RendezvousHash.select(candidate, nodes))) {
                return host;
            }
        }
        throw new IllegalStateException("failed to find host assigned to " + expectedNode);
    }

    /** 可编程探测传输器：记录调用次数/超时并返回预设结果。 */
    private static final class FakeTransport implements ProbeTransport {
        /** 每次探测返回的结果。 */
        private final ProbeResult result;
        /** 已调用探测次数。 */
        private int calls;
        /** 最近一次传入的超时时间。 */
        private long lastTimeoutMs;
        /** 最近一次传入的探测目标。 */
        private ProbeTarget lastTarget;

        private FakeTransport(ProbeResult result) {
            this.result = result;
        }

        @Override
        public ProbeResult probe(ProbeTarget target, long timeoutMs) {
            calls++;
            lastTimeoutMs = timeoutMs;
            lastTarget = target;
            return result;
        }
    }

    /** 同步直接执行器：让探测任务在 scanOnce 调用线程内立即执行，测试确定性。 */
    private static final class DirectExecutorService extends AbstractExecutorService {
        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return Collections.emptyList();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }
    }

    /** 队列执行器：仅缓存提交的任务，由测试显式 runAll 驱动在途/去重场景。 */
    private static final class QueuedExecutorService extends AbstractExecutorService {
        /** 已提交但尚未执行的任务。 */
        private final List<Runnable> tasks = new ArrayList<Runnable>();

        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            List<Runnable> copy = new ArrayList<Runnable>(tasks);
            tasks.clear();
            return copy;
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        /** 依次执行当前队列中的全部任务。 */
        private void runAll() {
            List<Runnable> pending = new ArrayList<Runnable>(tasks);
            tasks.clear();
            for (Runnable task : pending) {
                task.run();
            }
        }
    }
}
