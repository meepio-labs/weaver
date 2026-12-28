package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;
import com.meepio.middleware.weaver.server.admin.query.InstanceQuery;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.query.ServiceQuery;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import com.meepio.middleware.weaver.server.admin.session.SessionView;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 管理面只读适配器单测：覆盖服务目录、实例合并/内部视图、会话脱敏、推送计数与关键只读约束。
 *
 * <p>测试全部使用 {@link ManualClock} 与真实 AP/CP 领域对象，不依赖真实时间等待；
 * 重点验证：AP/CP 服务键归一与去重、查询不触发 AP 状态懒创建、合并视图不泄漏内部字段、
 * 内部调试视图暴露墓碑与健康 overlay 证据、会话视图永不携带 resumeToken。</p>
 */
class AdminPortAdaptersTest {
    /** 固定虚拟起始时间。 */
    private static final long START_MS = 1_000_000L;
    /** 测试命名空间。 */
    private static final String NS = "ns";
    /** AP 侧 orders 服务（cluster=default）。 */
    private static final ServiceKey ORDERS = ServiceKey.of(NS, "default", "orders");
    /** AP 侧 payments 服务（仅测试目录并集）。 */
    private static final ServiceKey PAYMENTS = ServiceKey.of(NS, "default", "payments");
    /** 管理面 orders 标识。 */
    private static final ServiceId ORDERS_ID = ServiceId.of(NS, "default", "orders");
    /** 管理面 payments 标识。 */
    private static final ServiceId PAYMENTS_ID = ServiceId.of(NS, "default", "payments");

    /** 本用例虚拟时钟。 */
    private final ManualClock clock = new ManualClock(START_MS);
    /** 本用例 AP 引擎（本地源节点 node-a、epoch=7）。 */
    private final ApEngine engine = new ApEngine("node-a", 7L, RegistryConfig.defaults(), clock, null);

    /**
     * 场景：服务目录合并 AP 与 CP 服务，CP 空 cluster 归一到 default；查询只读不创建 AP 状态。
     */
    @Test
    void serviceCatalogMergesApAndCpWithoutCreatingApState() {
        registerBaseApInstances();
        final CpViewState cpState = cpState();
        AdminServiceCatalogAdapter adapter = new AdminServiceCatalogAdapter(engine,
                new Supplier<CpViewState>() {
                    @Override
                    public CpViewState get() {
                        return cpState;
                    }
                }, clock);

        PageResult<ServiceSummary> page = adapter.list(new ServiceQuery("", "", PageRequest.of(1, 50, 50, 200)));
        assertThat(page.total()).isEqualTo(2L);
        assertThat(page.items()).extracting(ServiceSummary::service)
                .containsExactly(ORDERS_ID, PAYMENTS_ID);

        ServiceSummary orders = page.items().get(0);
        assertThat(orders.service()).isEqualTo(ORDERS_ID);
        assertThat(orders.apRev()).isEqualTo(engine.apRev(ORDERS));
        assertThat(orders.cpRev()).isEqualTo(42L);
        // 10.0.0.1（AP 临时+CP 持久合并、健康 UNHEALTHY）+ 10.0.0.2（仅 CP 持久、默认 HEALTHY）。
        assertThat(orders.instanceCount()).isEqualTo(2L);
        assertThat(orders.healthyCount()).isEqualTo(1L);
        assertThat(orders.unhealthyCount()).isEqualTo(1L);
        assertThat(orders.unknownCount()).isEqualTo(0L);
        // 10.0.0.9 注销后生成 AP 墓碑；存活记录来源节点只有 node-a。
        assertThat(orders.tombstoneCount()).isEqualTo(1L);
        assertThat(orders.sourceCount()).isEqualTo(1);

        ServiceSummary payments = page.items().get(1);
        // 仅 CP 存在的事件：apRev=0、cpRev=55、实例数来自 CP 持久实例。
        assertThat(payments.apRev()).isEqualTo(0L);
        assertThat(payments.cpRev()).isEqualTo(55L);
        assertThat(payments.instanceCount()).isEqualTo(1L);
        assertThat(payments.healthyCount()).isEqualTo(1L);
        assertThat(payments.sourceCount()).isEqualTo(0);

        // 关键只读约束：上述查询不得为仅 CP 存在的 payments 创建 AP 状态。
        assertThat(engine.serviceKeys()).containsExactly(ORDERS);

        // 过滤 + 分页：namespace 不匹配返回空，prefix 命中一个服务，越界页返回空列表且 total 不变。
        assertThat(adapter.list(new ServiceQuery("other", "", PageRequest.of(1, 50, 50, 200))).total())
                .isEqualTo(0L);
        PageResult<ServiceSummary> prefixed = adapter.list(new ServiceQuery(NS, "pay",
                PageRequest.of(1, 50, 50, 200)));
        assertThat(prefixed.items()).extracting(ServiceSummary::service).containsExactly(PAYMENTS_ID);
        PageResult<ServiceSummary> secondPage = adapter.list(new ServiceQuery("", "",
                PageRequest.of(2, 1, 1, 200)));
        assertThat(secondPage.items()).extracting(ServiceSummary::service).containsExactly(PAYMENTS_ID);
        assertThat(secondPage.hasMore()).isFalse();
        assertThat(adapter.list(new ServiceQuery("", "", PageRequest.of(9, 1, 1, 200))).items()).isEmpty();

        // describe：支持 CP 空 cluster 回退匹配；不存在服务返回 null。
        assertThat(adapter.describe(PAYMENTS_ID)).isNotNull();
        assertThat(adapter.describe(PAYMENTS_ID).cpRev()).isEqualTo(55L);
        assertThat(adapter.describe(ServiceId.of(NS, "default", "missing"))).isNull();
        assertThat(engine.serviceKeys()).containsExactly(ORDERS);
    }

    /**
     * 场景：同一 serviceName/cluster 下不同 group 在服务目录、实例列表与详情中完全隔离。
     */
    @Test
    void isolatesGroupsInCatalogAndInstanceQueries() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), InstanceRegistration.of(ORDERS, "10.0.0.1", 8080,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "default"));
        ServiceKey gray = ServiceKey.of(NS, "gray", "orders");
        engine.register(session.sessionId(), InstanceRegistration.of(gray, "10.0.0.2", 8081,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "default"));

        AdminServiceCatalogAdapter catalog = new AdminServiceCatalogAdapter(engine, null, clock);
        PageResult<ServiceSummary> all = catalog.list(
                new ServiceQuery("", "", PageRequest.of(1, 50, 50, 200)));
        assertThat(all.total()).isEqualTo(2L);
        PageResult<ServiceSummary> grayOnly = catalog.list(
                new ServiceQuery(NS, "gray", "", PageRequest.of(1, 50, 50, 200)));
        assertThat(grayOnly.total()).isEqualTo(1L);
        assertThat(grayOnly.items().get(0).service())
                .isEqualTo(ServiceId.of(NS, "gray", "orders"));
        assertThat(grayOnly.items().get(0).service().path()).isEqualTo("ns/gray/orders");
        assertThat(catalog.describe(ServiceId.of(NS, "gray", "orders")).instanceCount())
                .isEqualTo(1L);

        AdminInstanceQueryAdapter instances = new AdminInstanceQueryAdapter(engine, null, clock);
        PageResult<InstanceView> defaultViews = instances.list(
                new InstanceQuery(NS, "default", "orders", "default", false, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.CLIENT_MERGED);
        assertThat(defaultViews.items()).extracting(InstanceView::host).containsExactly("10.0.0.1");
        PageResult<InstanceView> grayViews = instances.list(
                new InstanceQuery(NS, "gray", "orders", "default", false, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.CLIENT_MERGED);
        assertThat(grayViews.items()).extracting(InstanceView::host).containsExactly("10.0.0.2");
        assertThat(grayViews.items().get(0).service().group()).isEqualTo("gray");
    }

    /**
     * 场景：合并视图复用客户端投影（过滤墓碑、合并 CP 字段），不输出任何内部字段。
     */
    @Test
    void mergedInstanceViewHidesInternalFieldsAndMergesCpPersistence() {
        String sessionId = registerBaseApInstances();
        final CpViewState cpState = cpState();
        AdminInstanceQueryAdapter adapter = new AdminInstanceQueryAdapter(engine,
                new Supplier<CpViewState>() {
                    @Override
                    public CpViewState get() {
                        return cpState;
                    }
                }, clock);

        PageResult<InstanceView> page = adapter.list(new InstanceQuery(NS, "default", "orders", "default", false, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.CLIENT_MERGED);
        assertThat(page.total()).isEqualTo(2L);
        assertThat(page.items()).extracting(InstanceView::host).containsExactly("10.0.0.1", "10.0.0.2");

        InstanceView merged = page.items().get(0);
        assertThat(merged.durability()).isEqualTo("PERSISTENT");
        assertThat(merged.health()).isEqualTo("UNHEALTHY");
        assertThat(merged.weight()).isEqualTo(50);
        assertThat(merged.enabled()).isTrue();
        assertThat(merged.ephemeralAlive()).isTrue();
        assertThat(merged.apRev()).isEqualTo(engine.apRev(ORDERS));
        assertThat(merged.cpRev()).isEqualTo(42L);
        assertThat(merged.instanceId()).isEqualTo("cp-orders-1");
        assertThat(merged.metadata()).containsEntry("tier", "gold").containsEntry("keep", "yes");
        assertThat(merged.protocol()).isEqualTo("https");
        assertThat(merged.zone()).isEqualTo("cp-zone");
        assertThat(merged.region()).isEqualTo("cp-region");
        assertThat(merged.version()).isEqualTo("2.0.0");
        assertThat(merged.createdAtMs()).isGreaterThan(0L);
        assertThat(merged.viewMode()).isEqualTo(InstanceViewMode.CLIENT_MERGED.name());
        // 合并视图严禁携带内部字段。
        assertThat(merged.sourceNodeId()).isEmpty();
        assertThat(merged.epoch()).isEqualTo(0L);
        assertThat(merged.seq()).isEqualTo(0L);
        assertThat(merged.sessionId()).isEmpty();
        assertThat(merged.healthSourceNodeId()).isEmpty();
        assertThat(merged.healthProbeEpoch()).isEqualTo(0L);
        assertThat(merged.healthProbeSeq()).isEqualTo(0L);
        assertThat(merged.deleted()).isFalse();
        assertThat(merged.deleteReason()).isEmpty();

        InstanceView cpOnly = page.items().get(1);
        assertThat(cpOnly.instanceId()).isEqualTo("cp-orders-2");
        assertThat(cpOnly.durability()).isEqualTo("PERSISTENT");
        assertThat(cpOnly.ephemeralAlive()).isFalse();
        assertThat(cpOnly.health()).isEqualTo("HEALTHY");
        // 实例权重 0 时回落服务策略默认权重 20。
        assertThat(cpOnly.weight()).isEqualTo(20);
        assertThat(cpOnly.createdAtMs()).isEqualTo(0L);
        assertThat(cpOnly.sourceNodeId()).isEmpty();

        // 即使误传 includeTombstones=true，合并视图也不输出墓碑。
        PageResult<InstanceView> withTombstones = adapter.list(new InstanceQuery(NS, "default", "orders", "default", true, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.CLIENT_MERGED);
        assertThat(withTombstones.total()).isEqualTo(2L);
        assertThat(withTombstones.items()).extracting(InstanceView::host).doesNotContain("10.0.0.9");

        // 单实例查询：CP-only 持久实例合并视图可见；内部调试视图只查 AP 账本所以返回 null。
        InstanceView described = adapter.describe(ORDERS_ID, "10.0.0.2", 8080, InstanceViewMode.CLIENT_MERGED);
        assertThat(described).isNotNull();
        assertThat(described.instanceId()).isEqualTo("cp-orders-2");
        assertThat(adapter.describe(ORDERS_ID, "10.0.0.2", 8080, InstanceViewMode.INTERNAL_DEBUG)).isNull();
        assertThat(adapter.describe(ORDERS_ID, "10.0.0.9", 8080, InstanceViewMode.CLIENT_MERGED)).isNull();
        assertThat(adapter.describe(PAYMENTS_ID, "10.0.0.3", 9090, InstanceViewMode.CLIENT_MERGED))
                .isNotNull();
        // 单会话变量在合并视图中不泄漏：再次确认 sessionId 字段为空。
        assertThat(sessionId).isNotEmpty();
        assertThat(merged.sessionId()).isNotEqualTo(sessionId);
    }

    /**
     * 场景：内部调试视图按 includeTombstones 输出 AP 账本，并附带健康 overlay 证据。
     */
    @Test
    void internalInstanceViewExposesTombstonesAndHealthEvidence() {
        String sessionId = registerBaseApInstances();
        AdminInstanceQueryAdapter adapter = new AdminInstanceQueryAdapter(engine, null, clock);

        PageResult<InstanceView> aliveOnly = adapter.list(new InstanceQuery(NS, "default", "orders", "default", false, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.INTERNAL_DEBUG);
        assertThat(aliveOnly.total()).isEqualTo(1L);
        InstanceView internal = aliveOnly.items().get(0);
        assertThat(internal.host()).isEqualTo("10.0.0.1");
        assertThat(internal.sourceNodeId()).isEqualTo("node-a");
        assertThat(internal.epoch()).isEqualTo(7L);
        assertThat(internal.seq()).isGreaterThan(0L);
        assertThat(internal.sessionId()).isEqualTo(sessionId);
        assertThat(internal.durability()).isEqualTo("EPHEMERAL");
        assertThat(internal.health()).isEqualTo("UNHEALTHY");
        assertThat(internal.weight()).isEqualTo(0);
        assertThat(internal.enabled()).isTrue();
        assertThat(internal.ephemeralAlive()).isTrue();
        assertThat(internal.apRev()).isEqualTo(engine.apRev(ORDERS));
        assertThat(internal.cpRev()).isEqualTo(0L);
        assertThat(internal.healthSourceNodeId()).isEqualTo("node-a");
        assertThat(internal.healthProbeEpoch()).isEqualTo(7L);
        assertThat(internal.healthProbeSeq()).isGreaterThan(0L);
        assertThat(internal.deleted()).isFalse();
        assertThat(internal.deleteReason()).isEmpty();
        assertThat(internal.viewMode()).isEqualTo(InstanceViewMode.INTERNAL_DEBUG.name());

        PageResult<InstanceView> withTombstones = adapter.list(new InstanceQuery(NS, "default", "orders", "default", true, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.INTERNAL_DEBUG);
        assertThat(withTombstones.total()).isEqualTo(2L);
        assertThat(withTombstones.items()).extracting(InstanceView::host)
                .containsExactly("10.0.0.1", "10.0.0.9");
        InstanceView tombstone = withTombstones.items().get(1);
        assertThat(tombstone.deleted()).isTrue();
        assertThat(tombstone.deleteReason()).isEqualTo("CLIENT_DEREGISTER");
        assertThat(tombstone.enabled()).isFalse();
        assertThat(tombstone.ephemeralAlive()).isFalse();
        assertThat(tombstone.sourceNodeId()).isEqualTo("node-a");
        assertThat(tombstone.health()).isEqualTo("HEALTHY");
        assertThat(tombstone.healthSourceNodeId()).isEmpty();

        // 单实例内部查询默认返回墓碑记录（调用方已显式进入调试视图）。
        InstanceView describedTombstone = adapter.describe(ORDERS_ID, "10.0.0.9", 8080,
                InstanceViewMode.INTERNAL_DEBUG);
        assertThat(describedTombstone).isNotNull();
        assertThat(describedTombstone.deleted()).isTrue();
        assertThat(adapter.list(new InstanceQuery(NS, "default", "payments", "default", false, PageRequest.of(1, 50, 50, 200)), InstanceViewMode.INTERNAL_DEBUG).total()).isEqualTo(0L);
        // 查询不存在的服务不创建 AP 状态。
        assertThat(engine.serviceKeys()).containsExactly(ORDERS);
    }

    /**
     * 场景：会话列表稳定分页、单会话查询，视图不包含 resumeToken 字段。
     */
    @Test
    void sessionViewsAreSortedPagedAndNeverExposeResumeToken() {
        SessionInfo first = engine.openSession();
        SessionInfo second = engine.openSession();
        AdminSessionQueryAdapter adapter = new AdminSessionQueryAdapter(engine);

        PageResult<SessionView> all = adapter.list(PageRequest.of(1, 50, 50, 200));
        assertThat(all.total()).isEqualTo(2L);
        assertThat(all.items()).extracting(SessionView::sessionId)
                .containsExactlyElementsOf(sortedIds(first.sessionId(), second.sessionId()));

        PageResult<SessionView> firstPage = adapter.list(PageRequest.of(1, 1, 1, 200));
        assertThat(firstPage.items()).hasSize(1);
        assertThat(firstPage.hasMore()).isTrue();
        PageResult<SessionView> secondPage = adapter.list(PageRequest.of(2, 1, 1, 200));
        assertThat(secondPage.items()).hasSize(1);
        assertThat(secondPage.hasMore()).isFalse();

        SessionView view = adapter.describe(first.sessionId());
        assertThat(view).isNotNull();
        assertThat(view.sourceNodeId()).isEqualTo("node-a");
        assertThat(view.epoch()).isEqualTo(7L);
        assertThat(view.state()).isEqualTo("ACTIVE");
        assertThat(view.createdAtMs()).isEqualTo(START_MS);
        assertThat(view.lastHeartbeatMs()).isEqualTo(START_MS);
        assertThat(adapter.describe("does-not-exist")).isNull();

        // 安全红线：SessionView 的公开属性中不存在 resumeToken（字段级白名单投影）。
        List<String> fieldNames = new ArrayList<String>();
        for (java.lang.reflect.Field field : SessionView.class.getDeclaredFields()) {
            fieldNames.add(field.getName());
        }
        assertThat(fieldNames).doesNotContain("resumeToken");
        assertThat(first.resumeToken()).isNotBlank();
    }

    /**
     * 场景：推送状态聚合订阅数、被订阅服务数、待推送服务数与会话总数。
     */
    @Test
    void pushStatusAggregatesSubscriptionsPendingQueueAndSessions() {
        engine.openSession();
        engine.openSession();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        PushDispatcher dispatcher = new PushDispatcher(engine, registry, clock, RegistryConfig.defaults());
        registry.add(new PushSubscriber() {
            @Override
            public String subscriberId() {
                return "sub-1";
            }

            @Override
            public ServiceKey serviceKey() {
                return ORDERS;
            }

            @Override
            public void offer(ClientServiceSnapshot snapshot) {
                // 只读状态测试不消费推送内容。
            }
        });
        dispatcher.markDirty(ORDERS, 3L, 0L);

        AdminPushStatusAdapter adapter = new AdminPushStatusAdapter(engine, registry, dispatcher, clock);
        PushStatusView view = adapter.status();
        assertThat(view.subscriptionCount()).isEqualTo(1);
        assertThat(view.subscribedServiceCount()).isEqualTo(1);
        assertThat(view.pendingPushServices()).isEqualTo(1);
        assertThat(view.sessionCount()).isEqualTo(2);
        assertThat(view.capturedAtMs()).isEqualTo(START_MS);
    }

    // ------------------------------------------------------------------
    // 夹具
    // ------------------------------------------------------------------

    /**
     * 注册 AP 基础实例并制造健康 overlay 与墓碑：
     * <ul>
     *   <li>10.0.0.1:8080 存活且健康翻转为 UNHEALTHY；</li>
     *   <li>10.0.0.9:8080 注册后主动注销生成 CLIENT_DEREGISTER 墓碑。</li>
     * </ul>
     *
     * @return 用于注册的会话 ID
     */
    private String registerBaseApInstances() {
        SessionInfo session = engine.openSession();
        Map<String, String> apMetadata = new TreeMap<String, String>();
        apMetadata.put("tier", "ap");
        apMetadata.put("keep", "yes");
        engine.register(session.sessionId(), InstanceRegistration.of(ORDERS, "10.0.0.1", 8080,
                apMetadata, "http", "ap-zone", "ap-region", "1.0.0", "default"));
        engine.register(session.sessionId(), InstanceRegistration.of(ORDERS, "10.0.0.9", 8080,
                Collections.<String, String>emptyMap(), "http", "ap-zone", "ap-region", "1.0.0", "default"));
        InstanceRecord tombstone = engine.deregister(session.sessionId(), InstanceKey.of(ORDERS, "10.0.0.9", 8080));
        assertThat(tombstone).isNotNull();
        assertThat(tombstone.deleted()).isTrue();
        assertThat(engine.probeHealth(ORDERS, InstanceKey.of(ORDERS, "10.0.0.1", 8080), HealthStatus.UNHEALTHY))
                .isTrue();
        return session.sessionId();
    }

    /**
     * 构造 CP 视图状态：orders（空 cluster 表示默认集群）与 payments 两个服务投影。
     *
     * @return 不可变 CP 视图状态
     */
    private static CpViewState cpState() {
        CpServiceKey cpOrders = CpServiceKey.of(NS, "default", "orders");
        Map<CpInstanceKey, PersistentInstance> orderInstances = new HashMap<CpInstanceKey, PersistentInstance>();
        CpInstanceKey order1Key = CpInstanceKey.of(cpOrders, "10.0.0.1", 8080);
        orderInstances.put(order1Key, PersistentInstance.of(order1Key,
                PersistentInstanceSpec.of("cp-orders-1", true, 50,
                        Collections.singletonMap("tier", "gold"), "https", "cp-zone", "cp-region", "2.0.0", "default"),
                "rv-1", 900L));
        CpInstanceKey order2Key = CpInstanceKey.of(cpOrders, "10.0.0.2", 8080);
        orderInstances.put(order2Key, PersistentInstance.of(order2Key,
                PersistentInstanceSpec.of("cp-orders-2", true, 0,
                        Collections.<String, String>emptyMap(), "http", "cp-zone", "cp-region", "2.0.0", "default"),
                "rv-2", 900L));
        CpServiceProjection ordersProjection = CpServiceProjection.of(cpOrders, 42L, orderInstances,
                ServicePolicy.of(cpOrders, 20, Collections.<String, String>emptyMap(), 500L), null, null);

        CpServiceKey cpPayments = CpServiceKey.of(NS, "default", "payments");
        Map<CpInstanceKey, PersistentInstance> paymentInstances = new HashMap<CpInstanceKey, PersistentInstance>();
        CpInstanceKey paymentKey = CpInstanceKey.of(cpPayments, "10.0.0.3", 9090);
        paymentInstances.put(paymentKey, PersistentInstance.of(paymentKey,
                PersistentInstanceSpec.of("cp-payments-1", true, 7,
                        Collections.<String, String>emptyMap(), "http", "zone-p", "region-p", "1.0.0", "default"),
                "rv-3", 900L));
        CpServiceProjection paymentsProjection = CpServiceProjection.of(cpPayments, 55L, paymentInstances,
                null, null, null);

        TreeMap<CpServiceKey, CpServiceProjection> services = new TreeMap<CpServiceKey, CpServiceProjection>();
        services.put(cpOrders, ordersProjection);
        services.put(cpPayments, paymentsProjection);
        return new CpViewState(55L, services, Collections.<String, com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.AclEntry>emptyMap(),
                Collections.<String, com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy>emptyMap());
    }

    /** 对两个会话 ID 做字典序排序，得到稳定期望顺序。 */
    private static List<String> sortedIds(String a, String b) {
        List<String> ids = new ArrayList<String>(Arrays.asList(a, b));
        Collections.sort(ids);
        return ids;
    }
}
