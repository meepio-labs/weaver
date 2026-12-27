package com.meepio.middleware.weaver.server.grpc.policy;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * 数据面策略守卫：在注册/订阅/快照读取入口执行 CP 策略投影的本地校验。
 *
 * <p>执行范围（全部只读、无副作用）：</p>
 * <ul>
 *   <li><b>命名空间启停</b>：CP {@link NamespaceConfig#enabled()} 为 false 时拒绝新注册、订阅与快照拉取
 *       （返回 {@link ErrorCode#PERMISSION_DENIED}）；注销/心跳/关闭不拦截，保证禁用后仍可优雅下线；</li>
 *   <li><b>本地近似实例配额</b>：按 CP {@link QuotaPolicy} 的 {@code maxInstances} 检查单服务实例数上限；
 *       计数基于本节点 AP 账本存活实例 + 本批已允许新增实例（不含 CP 持久实例与跨节点近似误差），
 *       超限返回 {@link ErrorCode#QUOTA_EXCEEDED}；批量注册按逐实例决策，允许部分成功；</li>
 *   <li><b>本地近似服务配额</b>：按 {@code maxServices} 检查命名空间服务数上限；服务集合为 AP 已知服务与
 *       CP 投影服务的并集；新增服务超限拒绝；</li>
 *   <li><b>未启用 CP / 无策略</b>：CP 视图供应器为空或无对应策略时一律放行，保持 M1 纯 AP 行为；</li>
 *   <li><b>ACL</b>：数据面当前没有认证主体（Hello 不携带凭据），不基于自报 {@code client_id} 伪造 ACL 判定；
 *       ACL 由 CP 写路径在 Leader 状态机按真实操作主体强制校验。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态；每次调用读取 AP 快照与 CP 不可变视图状态，可并发调用。</p>
 *
 * @since 0.1.0
 */
public final class DataPlanePolicyGuard {
    /** 本地 AP 引擎：服务集合与实例计数来源。 */
    private final ApEngine engine;
    /** CP 视图状态供应器；null 表示未启用 CP（策略一律放行）。 */
    private final Supplier<CpViewState> cpStateSupplier;

    /**
     * 构造数据面策略守卫。
     *
     * @param engine          AP 引擎，不能为空
     * @param cpStateSupplier CP 不可变视图状态供应器，可为 null（未启用 CP）
     */
    public DataPlanePolicyGuard(ApEngine engine, Supplier<CpViewState> cpStateSupplier) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.cpStateSupplier = cpStateSupplier;
    }

    /**
     * 批量校验一帧注册请求中的合法注册条目（逐条给出结论，支持部分成功）。
     *
     * <p>局部流程：读取一次 CP 视图状态 → 按需缓存命名空间既有服务集合与服务实例计数 →
     * 逐条执行命名空间启停、服务数配额、实例数配额校验 → 允许的新实例/新服务计入本批临时额度，
     * 供同批后续条目连续计数。</p>
     *
     * @param registrations 已通过语法校验的注册条目列表，不能为空
     * @return 与入参等长、顺序一致的逐条结论列表（永不为 null）
     */
    public List<PolicyDecision> checkRegistrations(List<InstanceRegistration> registrations) {
        Objects.requireNonNull(registrations, "registrations");
        CpViewState state = cpStateSupplier == null ? null : cpStateSupplier.get();
        List<PolicyDecision> decisions = new ArrayList<PolicyDecision>(registrations.size());
        if (state == null) {
            for (int i = 0; i < registrations.size(); i++) {
                decisions.add(PolicyDecision.allow());
            }
            return decisions;
        }
        // 缓存命名空间内既有服务名集合（AP 在账服务 + CP 投影服务取并集），配额判断时复制使用。
        Map<String, Set<String>> servicesByNamespace = new HashMap<String, Set<String>>();
        // 缓存单服务当前存活实例键集合（本节点 AP 账本，只读快照）。
        Map<ServiceKey, Set<InstanceKey>> aliveKeysByService = new HashMap<ServiceKey, Set<InstanceKey>>();
        for (InstanceRegistration registration : registrations) {
            ServiceKey serviceKey = registration.serviceKey();
            String namespace = serviceKey.namespace();
            NamespaceConfig namespaceConfig = state.namespaces().get(namespace);
            if (namespaceConfig != null && !namespaceConfig.enabled()) {
                decisions.add(PolicyDecision.deny(ErrorCode.PERMISSION_DENIED,
                        "namespace disabled: " + namespace));
                continue;
            }
            QuotaPolicy quota = resolveQuota(state, namespace, serviceKey.serviceName());
            Set<String> namespaceServices = servicesByNamespace.get(namespace);
            if (namespaceServices == null) {
                namespaceServices = discoverServicesInNamespace(state, namespace);
                servicesByNamespace.put(namespace, namespaceServices);
            }
            if (quota != null && quota.maxServices() >= 0 && !namespaceServices.contains(serviceKey.serviceName())
                    && namespaceServices.size() >= quota.maxServices()) {
                decisions.add(PolicyDecision.deny(ErrorCode.QUOTA_EXCEEDED,
                        "namespace service quota exceeded: namespace=" + namespace
                                + ", maxServices=" + quota.maxServices()));
                continue;
            }
            if (quota != null && quota.maxInstances() >= 0) {
                Set<InstanceKey> aliveKeys = aliveKeysByService.get(serviceKey);
                if (aliveKeys == null) {
                    aliveKeys = discoverAliveInstanceKeys(serviceKey);
                    aliveKeysByService.put(serviceKey, aliveKeys);
                }
                InstanceKey key = registration.instanceKey();
                if (!aliveKeys.contains(key) && aliveKeys.size() >= quota.maxInstances()) {
                    decisions.add(PolicyDecision.deny(ErrorCode.QUOTA_EXCEEDED,
                            "service instance quota exceeded: service=" + serviceKey
                                    + ", maxInstances=" + quota.maxInstances()));
                    continue;
                }
            }
            // 本条目允许：把新服务与新实例计入本批临时额度，保证同批后续条目连续计数准确。
            namespaceServices.add(serviceKey.serviceName());
            if (quota != null && quota.maxInstances() >= 0) {
                aliveKeysByService.get(serviceKey).add(registration.instanceKey());
            }
            decisions.add(PolicyDecision.allow());
        }
        return decisions;
    }

    /**
     * 校验订阅入口的命名空间启停策略。
     *
     * @param serviceKey 订阅服务键，不能为空
     * @return 策略结论
     */
    public PolicyDecision checkSubscription(ServiceKey serviceKey) {
        return checkNamespaceOnly(serviceKey);
    }

    /**
     * 校验主动快照拉取入口的命名空间启停策略。
     *
     * @param serviceKey 服务键，不能为空
     * @return 策略结论
     */
    public PolicyDecision checkSnapshotFetch(ServiceKey serviceKey) {
        return checkNamespaceOnly(serviceKey);
    }

    /** 只检查命名空间是否被禁用；CP 未启用或命名空间未建配置时放行。 */
    private PolicyDecision checkNamespaceOnly(ServiceKey serviceKey) {
        Objects.requireNonNull(serviceKey, "serviceKey");
        CpViewState state = cpStateSupplier == null ? null : cpStateSupplier.get();
        if (state == null) {
            return PolicyDecision.allow();
        }
        NamespaceConfig config = state.namespaces().get(serviceKey.namespace());
        if (config != null && !config.enabled()) {
            return PolicyDecision.deny(ErrorCode.PERMISSION_DENIED,
                    "namespace disabled: " + serviceKey.namespace());
        }
        return PolicyDecision.allow();
    }

    /** 解析配额：精确服务优先，未命中回退命名空间通配 {@code *}。 */
    private static QuotaPolicy resolveQuota(CpViewState state, String namespace, String serviceName) {
        QuotaPolicy exact = state.quotaPolicies().get(QuotaPolicy.keyOf(namespace, serviceName));
        if (exact != null) {
            return exact;
        }
        return state.quotaPolicies().get(QuotaPolicy.keyOf(namespace, "*"));
    }

    /** 汇总命名空间内已知服务名：本节点 AP 在账服务 + CP 投影服务并集。 */
    private Set<String> discoverServicesInNamespace(CpViewState state, String namespace) {
        Set<String> services = new HashSet<String>();
        for (ServiceKey key : engine.serviceKeys()) {
            if (key.namespace().equals(namespace)) {
                services.add(key.serviceName());
            }
        }
        for (CpServiceKey key : state.services().keySet()) {
            if (key.namespace().equals(namespace)) {
                services.add(key.serviceName());
            }
        }
        return services;
    }

    /** 读取服务当前 AP 账本存活实例键集合（只读，不创建 AP 状态）。 */
    private Set<InstanceKey> discoverAliveInstanceKeys(ServiceKey serviceKey) {
        Set<InstanceKey> alive = new TreeSet<InstanceKey>();
        if (!engine.serviceKeys().contains(serviceKey)) {
            return alive;
        }
        InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);
        for (InstanceRecord record : snapshot.records().values()) {
            if (!record.deleted()) {
                alive.add(record.key());
            }
        }
        return alive;
    }
}
