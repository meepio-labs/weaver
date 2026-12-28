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

/** {@link CpServiceKeyAdapter} 单测：验证 AP/CP 服务键三元组映射与 CP 投影查找规则。 */
class CpServiceKeyAdapterTest {
    /** CP 服务键。 */
    private final CpServiceKey cpDefault = CpServiceKey.of("default", "default", "orders");

    /** 构造只含指定 CP 服务持久实例的状态快照。 */
    private static CpStateSnapshot snapshotWith(CpServiceKey serviceKey) {
        CpInstanceKey instanceKey = CpInstanceKey.of(serviceKey, "10.0.0.1", 8080);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 100,
                Collections.<String, String>emptyMap(), "http", "zone-a", "region-a", "1.0.0", "default");
        TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        instances.put(instanceKey, PersistentInstance.of(instanceKey, spec, "rv-1", 1L));
        return new CpStateSnapshot(instances, new TreeMap<CpServiceKey, ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<IdempotencyKey, IdempotencyRecord>(),
                0L, 0L, 1L);
    }

    /** AP/CP 三元组服务键互转保持字段一致。 */
    @Test
    void normalizesDefaultClusterBetweenSides() {
        assertThat(CpServiceKeyAdapter.toApKey(cpDefault))
                .isEqualTo(ServiceKey.of("default", "default", "orders"));
        assertThat(CpServiceKeyAdapter.toCpKey(ServiceKey.of("default", "default", "orders")))
                .isEqualTo(cpDefault);
        assertThat(CpServiceKeyAdapter.toCpKey(ServiceKey.of("default", "default", "orders")))
                .isEqualTo(CpServiceKey.of("default", "default", "orders"));
    }

    /** 按三元组查找命中 CP 投影。 */
    @Test
    void lookupFallsBackToEmptyClusterForDefaultCluster() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(1L, Collections.singleton(cpDefault), snapshotWith(cpDefault));

        ServiceKey apKey = ServiceKey.of("default", "default", "orders");
        CpServiceProjection projection = CpServiceKeyAdapter.lookup(cache.state(), apKey);

        assertThat(projection.cpRev()).isEqualTo(1L);
        assertThat(projection.persistentInstances()).hasSize(1);
    }

    /** 未命中返回空投影（cpRev=0、无实例），调用方无需判空。 */
    @Test
    void lookupReturnsEmptyProjectionWhenMissing() {
        CpProjectionCache cache = new CpProjectionCache();
        CpServiceProjection projection = CpServiceKeyAdapter.lookup(
                cache.state(), ServiceKey.of("default", "default", "missing"));

        assertThat(projection.cpRev()).isZero();
        assertThat(projection.persistentInstances()).isEmpty();
    }

    /** group 在 AP/CP 双方原样透传。 */
    @Test
    void preservesGroupAcrossBothSides() {
        CpServiceKey cpGray = CpServiceKey.of("default", "gray", "orders");
        assertThat(CpServiceKeyAdapter.toApKey(cpGray))
                .isEqualTo(ServiceKey.of("default", "gray", "orders"));
        assertThat(CpServiceKeyAdapter.toCpKey(ServiceKey.of("default", "gray", "orders")))
                .isEqualTo(cpGray);
    }

    /** 查找只匹配同 group 投影，默认分组不会回退到其他 group。 */
    @Test
    void lookupNeverFallsBackAcrossGroups() {
        CpServiceKey cpGray = CpServiceKey.of("default", "gray", "orders");
        CpProjectionCache cache = new CpProjectionCache();
        cache.apply(1L, Collections.singleton(cpGray), snapshotWith(cpGray));

        assertThat(CpServiceKeyAdapter.lookup(cache.state(),
                ServiceKey.of("default", "gray", "orders")).cpRev()).isEqualTo(1L);
        assertThat(CpServiceKeyAdapter.lookup(cache.state(),
                ServiceKey.of("default", "default", "orders")).cpRev()).isZero();
        assertThat(CpServiceKeyAdapter.lookup(cache.state(),
                ServiceKey.of("default", "canary", "orders")).cpRev()).isZero();
    }
}
