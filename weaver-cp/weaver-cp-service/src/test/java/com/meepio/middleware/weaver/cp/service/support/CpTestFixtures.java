package com.meepio.middleware.weaver.cp.service.support;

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

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** CP 服务层测试通用数据构造器：集中创建快照、实例与策略，减少各测试重复样板。 */
public final class CpTestFixtures {
    private CpTestFixtures() {
    }

    /** 构造持久实例。 */
    public static PersistentInstance instance(CpServiceKey serviceKey, String host, int port,
                                              String instanceId, int weight, Map<String, String> metadata,
                                              long updatedAtMs) {
        CpInstanceKey key = CpInstanceKey.of(serviceKey, host, port);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of(instanceId, true, weight, metadata,
                "grpc", "az1", "cn-north", "v1", "default");
        return PersistentInstance.of(key, spec, "rv-" + updatedAtMs, updatedAtMs);
    }

    /** 构造包含单服务完整数据（策略/实例/命名空间/配额/ACL）的快照。 */
    public static CpStateSnapshot richSnapshot(long appliedIndex) {
        CpServiceKey order = CpServiceKey.of("prod", "default", "order");
        Map<String, String> meta = new HashMap<String, String>();
        meta.put("env", "prod");
        meta.put("version", "1.0");
        PersistentInstance instance = instance(order, "10.0.0.1", 8080, "order-1", 100, meta, 1000L);

        Map<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        instances.put(instance.key(), instance);
        Map<CpServiceKey, ServicePolicy> policies = new TreeMap<CpServiceKey, ServicePolicy>();
        Map<String, String> attrs = new HashMap<String, String>();
        attrs.put("canary", "true");
        policies.put(order, ServicePolicy.of(order, 50, attrs, 2000L));
        Map<String, NamespaceConfig> namespaces = new TreeMap<String, NamespaceConfig>();
        namespaces.put("prod", NamespaceConfig.of("prod", "production", true, 3000L));
        Map<String, AclEntry> acls = new TreeMap<String, AclEntry>();
        AclEntry acl = AclEntry.of("acl-1", "alice", "prod", "order", "READ", true);
        acls.put(acl.entryId(), acl);
        Map<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy wildcard = QuotaPolicy.of("prod", "*", 100, 10);
        quotas.put(wildcard.key(), wildcard);
        Map<CpServiceKey, ServiceProbePolicy> probePolicies = new TreeMap<CpServiceKey, ServiceProbePolicy>();
        probePolicies.put(order, ServiceProbePolicy.of(order, true, "grpc", "/healthz", 9090,
                "orders.Orders", 2_000L, 300L, 4, 2, 2500L));
        return new CpStateSnapshot(instances, policies, namespaces, acls, quotas, probePolicies,
                new TreeMap<com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey,
                        com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord>(),
                0L, 0L, appliedIndex);
    }
}
