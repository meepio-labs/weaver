package com.meepio.middleware.weaver.ap.push.view;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ClientSnapshotAssembler} M2 合并视图单测：验证 AP 存活实例与 CP 持久实例按端点合并、
 * 持久实例独占输出、AP 墓碑过滤、健康 overlay 优先、权重/启用/策略投影以及摘要对策略敏感。
 */
class ClientSnapshotAssemblerCpMergeTest {
    /** 注入时钟，保证时间可复现。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, RegistryConfig.defaults(), clock, null);
    /** AP 侧测试服务键（namespace=default, cluster=default）。 */
    private final ServiceKey apService = InstanceFixtures.service("orders");
    /** 对应的 CP 服务键（默认集群用空 cluster 表示）。 */
    private final CpServiceKey cpService = CpServiceKey.of("default", "default", "orders");

    /** 构造指定端点的 CP 持久实例。 */
    private static PersistentInstance cpInstance(CpServiceKey serviceKey, String host, int port,
                                                String instanceId, boolean enabled, int weight,
                                                Map<String, String> metadata, String protocol, String zone,
                                                String region, String version) {
        CpInstanceKey key = CpInstanceKey.of(serviceKey, host, port);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of(instanceId, enabled, weight, metadata,
                protocol, zone, region, version, "default");
        return PersistentInstance.of(key, spec, "rv-1", 100L);
    }

    /** 构造包含给定实例与策略的 CP 服务投影。 */
    private static CpServiceProjection cpProjection(CpServiceKey serviceKey, long cpRev,
                                                    PersistentInstance... instances) {
        TreeMap<CpInstanceKey, PersistentInstance> map = new TreeMap<CpInstanceKey, PersistentInstance>();
        for (PersistentInstance instance : instances) {
            map.put(instance.key(), instance);
        }
        return CpServiceProjection.of(serviceKey, cpRev, map, null, null, null);
    }

    /** 同端点 AP 存活实例与 CP 持久实例合并为一条：PERSISTENT + ephemeralAlive=true，CP 元数据覆盖 AP。 */
    @Test
    void mergesApAndCpRecordAtSameEndpoint() {
        SessionInfo session = engine.openSession();
        Map<String, String> apMeta = new LinkedHashMap<String, String>();
        apMeta.put("shared", "from-ap");
        apMeta.put("apOnly", "yes");
        engine.register(session.sessionId(), InstanceFixtures.registration(apService, "10.0.0.1", 8080,
                "1.0.0", apMeta));

        Map<String, String> cpMeta = new LinkedHashMap<String, String>();
        cpMeta.put("shared", "from-cp");
        cpMeta.put("cpOnly", "yes");
        PersistentInstance cp = cpInstance(cpService, "10.0.0.1", 8080, "cp-inst-1", true, 200, cpMeta,
                "grpc", "zone-b", "region-b", "2.0.0");
        CpServiceKey policyKey = CpServiceKey.of("default", "default", "orders");
        ServicePolicy policy = ServicePolicy.of(policyKey, 50, Collections.singletonMap("tier", "gold"), 100L);
        CpServiceProjection projection = CpServiceProjection.of(policyKey, 7L,
                Collections.singletonMap(cp.key(), cp), policy, null, null);

        InternalApSnapshot internal = engine.captureInternalSnapshot(apService);
        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(internal, projection.cpRev(), projection);

        assertThat(view.cpRev()).isEqualTo(7L);
        assertThat(view.instances()).hasSize(1);
        ClientInstanceView instance = view.instances().get(0);
        assertThat(instance.durability()).isEqualTo(Durability.PERSISTENT);
        assertThat(instance.ephemeralAlive()).isTrue();
        assertThat(instance.instanceId()).isEqualTo("cp-inst-1");
        assertThat(instance.weight()).isEqualTo(200);
        assertThat(instance.enabled()).isTrue();
        assertThat(instance.protocol()).isEqualTo("grpc");
        assertThat(instance.zone()).isEqualTo("zone-b");
        assertThat(instance.region()).isEqualTo("region-b");
        assertThat(instance.version()).isEqualTo("2.0.0");
        assertThat(instance.metadata()).containsEntry("shared", "from-cp")
                .containsEntry("apOnly", "yes").containsEntry("cpOnly", "yes");
        assertThat(instance.health()).isEqualTo(HealthStatus.HEALTHY);
        assertThat(view.policy().enabled()).isTrue();
        assertThat(view.policy().defaultWeight()).isEqualTo(50);
        assertThat(view.policy().labels()).containsEntry("tier", "gold");
    }

    /** 仅存在于 CP 投影的持久实例也要输出，ephemeralAlive=false，权重回落服务默认权重。 */
    @Test
    void outputsPersistentOnlyInstanceAndFallsBackToPolicyWeight() {
        CpServiceKey policyKey = CpServiceKey.of("default", "default", "orders");
        ServicePolicy policy = ServicePolicy.of(policyKey, 80, Collections.<String, String>emptyMap(), 100L);
        PersistentInstance cpOnly = cpInstance(cpService, "10.0.0.9", 9090, "cp-only", true, 0,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0");
        CpServiceProjection projection = CpServiceProjection.of(policyKey, 3L,
                Collections.singletonMap(cpOnly.key(), cpOnly), policy, null, null);

        InternalApSnapshot internal = engine.captureInternalSnapshot(apService);
        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(internal, 3L, projection);

        assertThat(view.instances()).hasSize(1);
        ClientInstanceView instance = view.instances().get(0);
        assertThat(instance.key().host()).isEqualTo("10.0.0.9");
        assertThat(instance.key().port()).isEqualTo(9090);
        assertThat(instance.durability()).isEqualTo(Durability.PERSISTENT);
        assertThat(instance.ephemeralAlive()).isFalse();
        assertThat(instance.weight()).isEqualTo(80);
        assertThat(instance.health()).isEqualTo(HealthStatus.HEALTHY);
    }

    /** CP 实例禁用位拉低最终 enabled；AP 墓碑永远不进入客户端视图。 */
    @Test
    void disabledCpInstanceAndApTombstones() {
        SessionInfo session = engine.openSession();
        InstanceRegistration removed = InstanceFixtures.registration(apService, "10.0.0.2", 8080);
        engine.register(session.sessionId(), removed);
        engine.deregister(session.sessionId(), removed.instanceKey());
        PersistentInstance disabled = cpInstance(cpService, "10.0.0.1", 8080, "inst-1", false, 10,
                Collections.<String, String>emptyMap(), "http", "", "", "");
        CpServiceProjection projection = cpProjection(cpService, 5L, disabled);

        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(
                engine.captureInternalSnapshot(apService), 5L, projection);

        assertThat(view.instances()).hasSize(1);
        assertThat(view.instances().get(0).key().host()).isEqualTo("10.0.0.1");
        assertThat(view.instances().get(0).enabled()).isFalse();
    }

    /** 合并视图中健康状态仍完全由 AP 健康 overlay 驱动，CP 不参与健康裁决。 */
    @Test
    void healthComesFromApOverlayInMergedView() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = InstanceFixtures.registration(apService, "10.0.0.1", 8080);
        engine.register(session.sessionId(), reg);
        engine.probeHealth(apService, reg.instanceKey(), HealthStatus.UNHEALTHY);
        PersistentInstance cp = cpInstance(cpService, "10.0.0.1", 8080, "inst-1", true, 10,
                Collections.<String, String>emptyMap(), "http", "", "", "");

        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(
                engine.captureInternalSnapshot(apService), 1L, cpProjection(cpService, 1L, cp));

        assertThat(view.instances()).hasSize(1);
        assertThat(view.instances().get(0).health()).isEqualTo(HealthStatus.UNHEALTHY);
    }

    /** 服务策略标签/默认权重变化会改变 viewDigest，供客户端校验一致性。 */
    @Test
    void digestIsSensitiveToServicePolicy() {
        CpServiceKey policyKey = CpServiceKey.of("default", "default", "orders");
        CpServiceProjection base = CpServiceProjection.of(policyKey, 1L, null,
                ServicePolicy.of(policyKey, 10, Collections.singletonMap("tier", "silver"), 1L), null, null);
        CpServiceProjection changed = CpServiceProjection.of(policyKey, 1L, null,
                ServicePolicy.of(policyKey, 10, Collections.singletonMap("tier", "gold"), 1L), null, null);

        InternalApSnapshot internal = engine.captureInternalSnapshot(apService);
        ClientServiceSnapshot first = ClientSnapshotAssembler.assemble(internal, 1L, base);
        ClientServiceSnapshot second = ClientSnapshotAssembler.assemble(internal, 1L, changed);

        assertThat(second.viewDigest()).isNotEqualTo(first.viewDigest());
    }
}
