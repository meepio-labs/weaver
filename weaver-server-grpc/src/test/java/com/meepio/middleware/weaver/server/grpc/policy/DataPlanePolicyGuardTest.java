package com.meepio.middleware.weaver.server.grpc.policy;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DataPlanePolicyGuard} 单测：覆盖命名空间禁用、本地实例/服务配额、批量部分成功与 CP 未启用放行。
 */
class DataPlanePolicyGuardTest {
    /** 测试命名空间。 */
    private static final String NS = "ns";
    /** 测试服务。 */
    private static final ServiceKey ORDERS = ServiceKey.of(NS, "default", "orders");
    /** 另一测试服务。 */
    private static final ServiceKey PAYMENTS = ServiceKey.of(NS, "default", "payments");

    private final ManualClock clock = new ManualClock(1_000_000L);
    private final ApEngine engine = new ApEngine("node-a", 1L, RegistryConfig.defaults(), clock, null);

    private static InstanceRegistration registration(ServiceKey service, String host) {
        return InstanceRegistration.of(service, host, 8080, Collections.<String, String>emptyMap(),
                "http", "az", "bj", "1.0.0", "default");
    }

    private static CpViewState state(Map<String, NamespaceConfig> namespaces,
                                     Map<String, QuotaPolicy> quotas,
                                     Map<CpServiceKey, CpServiceProjection> services) {
        return new CpViewState(1L, services, namespaces,
                Collections.<String, AclEntry>emptyMap(), quotas);
    }

    /** 命名空间禁用：注册、订阅与快照拉取均返回 PERMISSION_DENIED；未启用 CP 时全部放行。 */
    @Test
    void disabledNamespaceRejectsDataPlaneEntryPoints() {
        Map<String, NamespaceConfig> namespaces = new TreeMap<String, NamespaceConfig>();
        namespaces.put(NS, NamespaceConfig.of(NS, "", false, 1L));
        final CpViewState view = state(namespaces, Collections.<String, QuotaPolicy>emptyMap(),
                Collections.<CpServiceKey, CpServiceProjection>emptyMap());
        DataPlanePolicyGuard guard = new DataPlanePolicyGuard(engine, new java.util.function.Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return view;
            }
        });

        PolicyDecision register = guard.checkRegistrations(
                Collections.singletonList(registration(ORDERS, "10.0.0.1"))).get(0);
        assertThat(register.allowed()).isFalse();
        assertThat(register.code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(register.message()).contains("namespace disabled");
        assertThat(guard.checkSubscription(ORDERS).code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(guard.checkSnapshotFetch(ORDERS).code()).isEqualTo(ErrorCode.PERMISSION_DENIED);

        // 未启用 CP（supplier=null）保持纯 AP 行为，一律放行。
        DataPlanePolicyGuard noCp = new DataPlanePolicyGuard(engine, null);
        assertThat(noCp.checkRegistrations(Collections.singletonList(registration(ORDERS, "10.0.0.1")))
                .get(0).allowed()).isTrue();
        assertThat(noCp.checkSubscription(ORDERS).allowed()).isTrue();
    }

    /** 批量注册逐条配额决策：已有实例更新不占新增额度，同批新实例累计，超限返回 QUOTA_EXCEEDED。 */
    @Test
    void localInstanceQuotaAllowsUpdatesAndRejectsOverflowInBatch() {
        String sessionId = engine.openSession().sessionId();
        engine.register(sessionId, registration(ORDERS, "10.0.0.1"));
        Map<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy quota = QuotaPolicy.of(NS, "orders", 2, -1);
        quotas.put(quota.key(), quota);
        final CpViewState view = state(Collections.<String, NamespaceConfig>emptyMap(), quotas,
                Collections.<CpServiceKey, CpServiceProjection>emptyMap());
        DataPlanePolicyGuard guard = new DataPlanePolicyGuard(engine, new java.util.function.Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return view;
            }
        });

        List<InstanceRegistration> batch = Arrays.asList(
                registration(ORDERS, "10.0.0.1"), // 既有实例更新 → 允许
                registration(ORDERS, "10.0.0.2"), // 新实例 1 → 允许（当前存活 1 + 1 = 2）
                registration(ORDERS, "10.0.0.3"), // 新实例 2 → 超限拒绝
                registration(ORDERS, "10.0.0.2")); // 同批已计入的新实例重复 → 允许
        List<PolicyDecision> decisions = guard.checkRegistrations(batch);
        assertThat(decisions).hasSize(4);
        assertThat(decisions.get(0).allowed()).isTrue();
        assertThat(decisions.get(1).allowed()).isTrue();
        assertThat(decisions.get(2).allowed()).isFalse();
        assertThat(decisions.get(2).code()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
        assertThat(decisions.get(2).message()).contains("maxInstances=2");
        assertThat(decisions.get(3).allowed()).isTrue();
    }

    /** 命名空间服务数配额：已有服务可继续注册；新服务超过 maxServices 被拒绝。 */
    @Test
    void localNamespaceServiceQuotaRejectsNewServicesOnly() {
        String sessionId = engine.openSession().sessionId();
        engine.register(sessionId, registration(ORDERS, "10.0.0.1"));
        Map<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy quota = QuotaPolicy.of(NS, "*", -1, 1);
        quotas.put(quota.key(), quota);
        final CpViewState view = state(Collections.<String, NamespaceConfig>emptyMap(), quotas,
                Collections.<CpServiceKey, CpServiceProjection>emptyMap());
        DataPlanePolicyGuard guard = new DataPlanePolicyGuard(engine, new java.util.function.Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return view;
            }
        });

        List<PolicyDecision> decisions = guard.checkRegistrations(Arrays.asList(
                registration(ORDERS, "10.0.0.2"),
                registration(PAYMENTS, "10.0.0.3")));
        assertThat(decisions.get(0).allowed()).isTrue();
        assertThat(decisions.get(1).allowed()).isFalse();
        assertThat(decisions.get(1).code()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
        assertThat(decisions.get(1).message()).contains("maxServices=1");
    }
}
