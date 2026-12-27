package com.meepio.middleware.weaver.ap.bridge;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link CpServiceKeyAdapter} 单测：验证 AP/CP 服务键归一化与默认集群回退查找规则。
 */
class CpServiceKeyAdapterTest {
    /** CP 默认集群（空 cluster）服务键。 */
    private final CpServiceKey cpDefault = CpServiceKey.of("default", "orders", "");

    /** 构造只含指定 CP 服务持久实例的状态快照。 */
    private static CpStateSnapshot snapshotWith(CpServiceKey serviceKey) {
        CpInstanceKey instanceKey = CpInstanceKey.of(serviceKey, "10.0.0.1", 8080);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 100,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0");
        TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        instances.put(instanceKey, PersistentInstance.of(instanceKey, spec, "rv-1", 1L));
        return new CpStateSnapshot(instances, new TreeMap<CpServiceKey, ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<IdempotencyKey, IdempotencyRecord>(),
                0L, 0L, 1L);
    }

    /** CP 空 cluster 归一化为 AP 默认集群；AP 默认集群归一化为 CP 空 cluster。 */
    @Test
    void normalizesDefaultClusterBetweenSides() {
        assertThat(CpServiceKeyAdapter.toApKey(cpDefault))
                .isEqualTo(ServiceKey.of("default", "orders", "default"));
        assertThat(CpServiceKeyAdapter.toCpKey(ServiceKey.of("default", "orders", "default")))
                .isEqualTo(cpDefault);
        assertThat(CpServiceKeyAdapter.toCpKey(ServiceKey.of("default", "orders", "canary")))
                .isEqualTo(CpServiceKey.of("default", "orders", "canary"));
    }

    /** AP 默认集群先精确匹配同 cluster 的 CP 投影，未命中再回退空 cluster。 */
    @Test
    void lookupFallsBackToEmptyClusterForDefaultCluster() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(1L, Collections.singleton(cpDefault), snapshotWith(cpDefault));

        ServiceKey apKey = ServiceKey.of("default", "orders", "default");
        CpServiceProjection projection = CpServiceKeyAdapter.lookup(cache.state(), apKey);

        assertThat(projection.cpRev()).isEqualTo(1L);
        assertThat(projection.persistentInstances()).hasSize(1);
    }

    /** 显式 cluster 的精确匹配优先于默认集群回退。 */
    @Test
    void lookupPrefersExactClusterMatch() {
        CpServiceKey exact = CpServiceKey.of("default", "orders", "default");
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(1L, Collections.singleton(cpDefault), snapshotWith(cpDefault));
        cache.apply(2L, Collections.singleton(exact), snapshotWith(exact));

        CpServiceProjection projection = CpServiceKeyAdapter.lookup(
                cache.state(), ServiceKey.of("default", "orders", "default"));

        assertThat(projection.cpRev()).isEqualTo(2L);
    }

    /** 未命中返回空投影（cpRev=0、无实例），调用方无需判空。 */
    @Test
    void lookupReturnsEmptyProjectionWhenMissing() {
        CpProjectionCache cache = new CpProjectionCache();
        CpServiceProjection projection = CpServiceKeyAdapter.lookup(
                cache.state(), ServiceKey.of("default", "missing", "canary"));

        assertThat(projection.cpRev()).isZero();
        assertThat(projection.persistentInstances()).isEmpty();
    }
}
