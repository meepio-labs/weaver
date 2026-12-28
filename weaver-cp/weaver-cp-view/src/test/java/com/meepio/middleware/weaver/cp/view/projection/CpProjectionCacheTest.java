package com.meepio.middleware.weaver.cp.view.projection;

import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.view.watch.CpViewChange;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CP 投影缓存单测：验证 per-service cpRev 只随受影响服务推进、无关服务投影引用不变、
 * 无数据服务从投影移除、监听器异常隔离。
 */
class CpProjectionCacheTest {
    /** 测试服务 A。 */
    private static final CpServiceKey SERVICE_A = CpServiceKey.of("ns", "default", "service-a");
    /** 测试服务 B。 */
    private static final CpServiceKey SERVICE_B = CpServiceKey.of("ns", "default", "service-b");
    /** 服务 A 的测试实例键。 */
    private static final CpInstanceKey INSTANCE_A = CpInstanceKey.of(SERVICE_A, "10.0.0.1", 8080);
    /** 服务 B 的测试实例键。 */
    private static final CpInstanceKey INSTANCE_B = CpInstanceKey.of(SERVICE_B, "10.0.0.2", 8080);

    /** 构造单实例持久记录。 */
    private static PersistentInstance instance(CpInstanceKey key, String rv) {
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-" + key.host(), true, 100,
                Collections.singletonMap("zone", "az1"), "http", "az1", "bj", "1.0.0", "default");
        return PersistentInstance.of(key, spec, rv, 100L);
    }

    /** 构造只含指定持久实例的状态快照。 */
    private static CpStateSnapshot snapshotWithInstances(PersistentInstance... instances) {
        TreeMap<CpInstanceKey, PersistentInstance> map = new TreeMap<CpInstanceKey, PersistentInstance>();
        for (PersistentInstance instance : instances) {
            map.put(instance.key(), instance);
        }
        return snapshotWithInstances(0L, map);
    }

    /** 构造指定 appliedIndex 与实例集合的状态快照（用于快照安装场景）。 */
    private static CpStateSnapshot snapshotWithInstances(long appliedIndex,
                                                        TreeMap<CpInstanceKey, PersistentInstance> map) {
        return new CpStateSnapshot(map, new TreeMap<CpServiceKey, ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<IdempotencyKey, IdempotencyRecord>(),
                0L, 0L, appliedIndex);
    }

    /** cpRev 按服务隔离推进，无关服务的投影对象与版本保持不变，监听器只收到受影响服务。 */
    @Test
    void cpRevAdvancesOnlyForAffectedServices() {
        CpProjectionCache cache = new CpProjectionCache();
        List<CpViewChange> events = new ArrayList<CpViewChange>();
        cache.addListener(events::add);

        cache.apply(1L, Collections.singleton(SERVICE_A),
                snapshotWithInstances(instance(INSTANCE_A, "1")));
        CpServiceProjection projectionA = cache.state().projection(SERVICE_A);
        assertThat(projectionA.cpRev()).isEqualTo(1L);
        assertThat(projectionA.persistentInstances()).containsOnlyKeys(INSTANCE_A);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).affectedServices()).containsExactly(SERVICE_A);

        // 只写服务 B：服务 A 的投影引用与 cpRev 原样保留，不触发全量重建。
        cache.apply(2L, Collections.singleton(SERVICE_B),
                snapshotWithInstances(instance(INSTANCE_A, "1"), instance(INSTANCE_B, "2")));
        assertThat(cache.appliedIndex()).isEqualTo(2L);
        assertThat(cache.state().projection(SERVICE_A)).isSameAs(projectionA);
        assertThat(cache.state().projection(SERVICE_A).cpRev()).isEqualTo(1L);
        assertThat(cache.state().projection(SERVICE_B).cpRev()).isEqualTo(2L);
        assertThat(events).hasSize(2);
        assertThat(events.get(1).affectedServices()).containsExactly(SERVICE_B);

        // 空受影响集合（例如幂等重放）：推进全局 appliedIndex 但不通知任何监听器。
        cache.apply(3L, Collections.emptySet(), snapshotWithInstances(instance(INSTANCE_A, "1")));
        assertThat(cache.appliedIndex()).isEqualTo(3L);
        assertThat(cache.state().projection(SERVICE_A).cpRev()).isEqualTo(1L);
        assertThat(events).hasSize(2);
    }

    /** 服务已无持久实例且无策略时保留空投影墓碑：不参与目录可见数据，但 cpRev 推进保证删除快照可被客户端接受。 */
    @Test
    void emptyServiceRetainsTombstoneWithMonotonicCpRev() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(1L, Collections.singleton(SERVICE_A),
                snapshotWithInstances(instance(INSTANCE_A, "1")));
        assertThat(cache.state().services()).containsKey(SERVICE_A);

        cache.apply(2L, Collections.singleton(SERVICE_A), snapshotWithInstances());
        assertThat(cache.state().services()).containsKey(SERVICE_A);
        CpServiceProjection tombstone = cache.state().projection(SERVICE_A);
        assertThat(tombstone.cpRev()).isEqualTo(2L);
        assertThat(tombstone.persistentInstances()).isEmpty();
        assertThat(tombstone.servicePolicy()).isEmpty();
        assertThat(tombstone.hasVisibleData()).isFalse();
    }

    /** 单个监听器抛异常不影响其他监听器收到事件，也不会中断 apply。 */
    @Test
    void listenerFailureIsIsolated() {
        CpProjectionCache cache = new CpProjectionCache();
        List<CpServiceKey> received = new ArrayList<CpServiceKey>();
        cache.addListener(change -> {
            throw new IllegalStateException("boom");
        });
        cache.addListener(change -> received.addAll(change.affectedServices()));

        cache.apply(1L, Collections.singleton(SERVICE_A),
                snapshotWithInstances(instance(INSTANCE_A, "1")));
        assertThat(received).containsExactly(SERVICE_A);
        assertThat(cache.state().projection(SERVICE_A).cpRev()).isEqualTo(1L);
    }

    /** 安装完整快照时全量重建投影：新服务出现、旧服务消失都要通知，cpRev 取快照 appliedIndex。 */
    @Test
    void installRebuildsAllProjectionsAndNotifiesChangedServices() {
        CpProjectionCache cache = new CpProjectionCache();
        // 先写入 A、B 两个服务，构造“安装快照后 B 被删除”的场景。
        cache.apply(1L, Collections.singleton(SERVICE_A),
                snapshotWithInstances(1L, mapOf(instance(INSTANCE_A, "1"))));
        cache.apply(2L, Collections.singleton(SERVICE_B),
                snapshotWithInstances(2L, mapOf(instance(INSTANCE_A, "1"), instance(INSTANCE_B, "2"))));

        List<CpViewChange> events = new ArrayList<CpViewChange>();
        cache.addListener(events::add);

        // 快照只包含 A（B 已不存在），appliedIndex 前进到 5。
        cache.install(snapshotWithInstances(5L, mapOf(instance(INSTANCE_A, "5"))));

        assertThat(cache.appliedIndex()).isEqualTo(5L);
        assertThat(cache.state().services()).containsKeys(SERVICE_A, SERVICE_B);
        assertThat(cache.state().projection(SERVICE_A).cpRev()).isEqualTo(5L);
        assertThat(cache.state().projection(SERVICE_A).persistentInstances()).containsOnlyKeys(INSTANCE_A);
        // B 在快照中已删除：保留空投影墓碑（cpRev 推进到快照 appliedIndex，无可见数据）。
        assertThat(cache.state().projection(SERVICE_B).cpRev()).isEqualTo(5L);
        assertThat(cache.state().projection(SERVICE_B).hasVisibleData()).isFalse();
        assertThat(events).hasSize(1);
        // 通知集合覆盖快照中的服务与旧视图中的服务，保证 B 的观察者能感知到删除。
        assertThat(events.get(0).affectedServices()).containsExactly(SERVICE_A, SERVICE_B);
    }

    /** 探测策略写入不进入客户端服务投影、不通知监听器，但必须发布到新视图状态供探测调度读取。 */
    @Test
    void probePolicyIsPublishedWithoutAffectingClientProjections() {
        CpProjectionCache cache = new CpProjectionCache();
        List<CpViewChange> events = new ArrayList<CpViewChange>();
        cache.addListener(events::add);
        ServiceProbePolicy policy = ServiceProbePolicy.of(SERVICE_A, true, "grpc", "/healthz", 9090,
                "orders.Orders", 2_000L, 300L, 4, 2, 500L);
        TreeMap<CpServiceKey, ServiceProbePolicy> probes = new TreeMap<CpServiceKey, ServiceProbePolicy>();
        probes.put(SERVICE_A, policy);
        CpStateSnapshot snapshot = new CpStateSnapshot(
                new TreeMap<CpInstanceKey, PersistentInstance>(),
                new TreeMap<CpServiceKey, ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), probes,
                new TreeMap<IdempotencyKey, IdempotencyRecord>(), 0L, 0L, 7L);

        cache.apply(7L, Collections.<CpServiceKey>emptySet(), snapshot);

        assertThat(cache.state().probePolicies()).containsEntry(SERVICE_A, policy);
        // 探测策略属于服务端内部配置：不创建客户端服务投影，也不触发监听器通知。
        assertThat(cache.state().services()).doesNotContainKey(SERVICE_A);
        assertThat(events).isEmpty();
    }

    /** 安装索引落后的快照必须拒绝，避免投影版本回退导致客户端读到旧视图。 */
    @Test
    void installRejectsAppliedIndexRegression() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(10L, Collections.singleton(SERVICE_A),
                snapshotWithInstances(10L, mapOf(instance(INSTANCE_A, "10"))));

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                cache.install(snapshotWithInstances(9L, mapOf(instance(INSTANCE_A, "9")))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not regress");
        assertThat(cache.appliedIndex()).isEqualTo(10L);
        assertThat(cache.state().projection(SERVICE_A).cpRev()).isEqualTo(10L);
    }

    /** 构造实例映射的便捷方法。 */
    private static TreeMap<CpInstanceKey, PersistentInstance> mapOf(PersistentInstance... instances) {
        TreeMap<CpInstanceKey, PersistentInstance> map = new TreeMap<CpInstanceKey, PersistentInstance>();
        for (PersistentInstance instance : instances) {
            map.put(instance.key(), instance);
        }
        return map;
    }
}
