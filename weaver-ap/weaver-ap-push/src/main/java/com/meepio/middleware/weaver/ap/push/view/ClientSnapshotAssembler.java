package com.meepio.middleware.weaver.ap.push.view;

import com.meepio.middleware.weaver.ap.model.health.HealthConvergence;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 把内部 AP 快照（以及可选的 CP 服务投影）投影为客户端可见的合并服务快照。
 * <p>
 * 仅输入 AP 时（M1 行为，{@code cpProjection == null}）的投影规则：
 * <ol>
 *   <li>跳过所有墓碑（{@code record.deleted()}）；</li>
 *   <li>对每个存活实例，将其全部健康 overlay 记录按 {@code HealthConvergence} 收敛为单一状态；</li>
 *   <li>权重为 0、启用为 true、策略为默认策略。</li>
 * </ol>
 * <p>
 * 同时输入 CP 服务投影时（M2 合并视图，设计 §9.1）的合并规则：
 * <ol>
 *   <li><b>存在性/去重</b>：以“服务 + 端点(host:port)”匹配 AP 存活实例与 CP 持久实例，同一端点只输出一条，
 *       {@code durability} 标记为 {@code PERSISTENT}，并保留 {@code ephemeralAlive=true} 信息；</li>
 *   <li><b>元数据</b>：CP 实例级显式配置覆盖 AP 实例元数据（未设置的 AP 自定义标签保留），
 *       协议/可用区/地域/版本字段遵循同样的“CP 非空优先”规则；</li>
 *   <li><b>权重/启用</b>：权重以 CP 为准（持久实例权重 &gt; 0 时取实例值，否则取服务策略默认权重）；
 *       启用位 = CP 实例启用位（无 CP 实例时为 true）与服务策略启用位同时为真；</li>
 *   <li><b>健康</b>：始终以 AP 健康 overlay 收敛结果为准，无 overlay 默认 {@code HEALTHY}；</li>
 *   <li><b>墓碑</b>：AP 墓碑永远不输出；仅存在于 CP 投影的持久实例即使无 AP 记录也会输出；</li>
 *   <li><b>敏感信息</b>：不输出 anchor、epoch/seq、墓碑标记、健康 overlay 明细等内部字段。</li>
 * </ol>
 * <p>
 * 输出实例顺序：按 {@link InstanceKey} 全序（服务键 → host → port）排序，保证同一视图在不同节点
 * 上装配出的列表顺序、序列化字节与摘要完全一致。
 * <p>
 * 这是四类快照隔离约束的落地点：本类只做单向投影，绝不把内部 anchor/epoch 元数据带出去。
 */
public final class ClientSnapshotAssembler {
    /** 工具类，不允许实例化。 */
    private ClientSnapshotAssembler() {
    }

    /**
     * 仅基于内部 AP 快照执行投影（M1 单节点 AP 行为，CP 侧按空投影处理）。
     *
     * @param internal 内部 AP 快照（带不可变视图引用）
     * @param cpRev    CP 全局版本（M1 传 0；M2 传当前 appliedIndex）
     * @return 客户端可见合并快照
     */
    public static ClientServiceSnapshot assemble(InternalApSnapshot internal, long cpRev) {
        return assemble(internal, cpRev, null, "");
    }

    /**
     * 基于内部 AP 快照与 CP 服务投影执行合并投影（M2 合并视图）。
     *
     * @param internal     内部 AP 快照（不可变视图引用），不能为空
     * @param cpRev        该服务 CP 投影版本（应等于 {@code cpProjection.cpRev()}；无 CP 投影时传 0）
     * @param cpProjection CP 服务投影，可为 null（等价于该服务尚无任何 CP 数据）
     * @return 客户端可见合并快照
     */
    public static ClientServiceSnapshot assemble(InternalApSnapshot internal, long cpRev,
                                                 CpServiceProjection cpProjection) {
        return assemble(internal, cpRev, cpProjection, "");
    }

    /**
     * 基于内部 AP 快照与 CP 服务投影执行合并投影，并按可选 cluster 过滤实例。
     *
     * @param internal      内部 AP 快照，不能为空
     * @param cpRev         该服务 CP 投影版本（无 CP 投影时传 0）
     * @param cpProjection  CP 服务投影，可为 null
     * @param clusterFilter 可选集群过滤；null 或空串表示不过滤（输出全部集群实例）
     * @return 客户端可见合并快照（摘要按过滤后的实例列表重新计算）
     */
    public static ClientServiceSnapshot assemble(InternalApSnapshot internal, long cpRev,
                                                 CpServiceProjection cpProjection, String clusterFilter) {
        ClientServicePolicy policy = resolvePolicy(cpProjection);
        // CP 持久实例按端点索引：AP 临时实例与 CP 持久实例共享同一服务三元组，按 host:port 对齐合并。
        TreeMap<Endpoint, PersistentInstance> cpByEndpoint = indexPersistentInstances(cpProjection);
        // 合并结果用有序 Map 承载：TreeMap 天然按 InstanceKey 全序输出，保证跨节点顺序与摘要稳定。
        TreeMap<InstanceKey, ClientInstanceView> merged = new TreeMap<InstanceKey, ClientInstanceView>();

        // 第一轮：投影全部 AP 存活实例，并与同端点的 CP 持久实例合并（存在性/元数据/权重/启用/健康）。
        for (Map.Entry<InstanceKey, InstanceRecord> entry : internal.records().entries()) {
            InstanceRecord record = entry.getValue();
            if (record.deleted()) {
                // AP 墓碑永远不输出给客户端（设计 §9.1 第 6 条）。
                continue;
            }
            PersistentInstance cpInstance = cpByEndpoint.remove(new Endpoint(record.key().host(),
                    record.key().port()));
            HealthStatus health = resolveHealth(internal, record.key());
            merged.put(record.key(), mergeApInstance(record, cpInstance, health, policy));
        }

        // 第二轮：仅存在于 CP 投影的持久实例（AP 侧没有存活记录）同样要输出给客户端。
        if (cpProjection != null) {
            for (PersistentInstance cpInstance : cpByEndpoint.values()) {
                CpInstanceKey cpKey = cpInstance.key();
                InstanceKey key = InstanceKey.of(internal.serviceKey(), cpKey.host(), cpKey.port());
                if (merged.containsKey(key)) {
                    // 理论上不会发生（端点已匹配），这里保留防御：避免同端点重复输出。
                    continue;
                }
                HealthStatus health = resolveHealth(internal, key);
                merged.put(key, persistentOnlyView(key, cpInstance, health, policy));
            }
        }

        String filter = clusterFilter == null ? "" : clusterFilter;
        List<ClientInstanceView> views = new ArrayList<ClientInstanceView>(merged.size());
        for (ClientInstanceView view : merged.values()) {
            if (!filter.isEmpty() && !filter.equals(view.cluster())) {
                continue;
            }
            views.add(view);
        }
        String digest = digest(internal, cpRev, policy, views);
        return new ClientServiceSnapshot(internal.serviceKey(), internal.apRev(), cpRev, views, policy, digest);
    }

    /**
     * 合并 AP 存活实例与可选的 CP 持久实例为一条客户端实例视图。
     *
     * @param record     AP 存活记录（非墓碑）
     * @param cpInstance 同端点的 CP 持久实例，可为 null
     * @param health     AP 健康 overlay 收敛结果
     * @param policy     服务级策略投影（用于默认权重与启用位）
     * @return 客户端实例视图
     */
    private static ClientInstanceView mergeApInstance(InstanceRecord record, PersistentInstance cpInstance,
                                                      HealthStatus health, ClientServicePolicy policy) {
        if (cpInstance == null) {
            // 纯 AP 临时实例：权重取 CP 服务默认权重（AP 不承载权重），启用位受服务策略控制。
            return new ClientInstanceView(record.key(), record.instanceId(), record.durability(), health,
                    policy.defaultWeight(), policy.enabled(), record.metadata(), record.protocol(),
                    record.zone(), record.region(), record.version(), record.cluster(), true);
        }
        // 同端点同时存在持久实例与临时实例：只输出一条，durability=PERSISTENT，保留 ephemeralAlive=true。
        TreeMap<String, String> metadata = new TreeMap<String, String>(record.metadata());
        metadata.putAll(cpInstance.metadata());
        return new ClientInstanceView(record.key(), preferNonEmpty(cpInstance.instanceId(), record.instanceId()),
                Durability.PERSISTENT, health, resolveWeight(cpInstance, policy),
                policy.enabled() && cpInstance.enabled(), metadata,
                preferNonEmpty(cpInstance.protocol(), record.protocol()),
                preferNonEmpty(cpInstance.zone(), record.zone()),
                preferNonEmpty(cpInstance.region(), record.region()),
                preferNonEmpty(cpInstance.version(), record.version()),
                preferNonEmpty(cpInstance.cluster(), record.cluster()), true);
    }

    /**
     * 构造仅存在于 CP 投影的持久实例视图（AP 无存活记录，但仍可能有探测健康 overlay）。
     *
     * @param key        映射回 AP 语义的实例键（服务键取自 AP 快照）
     * @param cpInstance CP 持久实例
     * @param health     AP 健康 overlay 收敛结果（无 overlay 时由调用方保证为 HEALTHY）
     * @param policy     服务级策略投影
     * @return 客户端实例视图
     */
    private static ClientInstanceView persistentOnlyView(InstanceKey key, PersistentInstance cpInstance,
                                                         HealthStatus health, ClientServicePolicy policy) {
        return new ClientInstanceView(key, cpInstance.instanceId(), Durability.PERSISTENT, health,
                resolveWeight(cpInstance, policy), policy.enabled() && cpInstance.enabled(),
                cpInstance.metadata(), cpInstance.protocol(), cpInstance.zone(), cpInstance.region(),
                cpInstance.version(), cpInstance.cluster(), false);
    }

    /**
     * 计算实例生效权重：持久实例显式权重（&gt;0）优先，否则回落服务策略默认权重。
     *
     * <p>约定：实例权重 0 表示“未显式配置”，使用服务默认权重；需要完全摘流请使用启用位而非权重 0。</p>
     */
    private static int resolveWeight(PersistentInstance cpInstance, ClientServicePolicy policy) {
        if (cpInstance != null && cpInstance.weight() > 0) {
            return cpInstance.weight();
        }
        return policy.defaultWeight();
    }

    /**
     * 将 CP 服务投影折合为客户端可见服务策略：
     * 无策略时返回默认策略（enabled=true/defaultWeight=0/无标签），有策略时投影默认权重与扩展标签。
     */
    private static ClientServicePolicy resolvePolicy(CpServiceProjection cpProjection) {
        if (cpProjection == null) {
            return ClientServicePolicy.defaultPolicy();
        }
        ServicePolicy servicePolicy = cpProjection.servicePolicy().orElse(null);
        if (servicePolicy == null) {
            return ClientServicePolicy.defaultPolicy();
        }
        // CP 服务策略当前没有独立启用位，统一按启用处理；扩展属性投影为 labels。
        return ClientServicePolicy.of(true, servicePolicy.defaultWeight(), servicePolicy.attributes());
    }

    /** 按 host:port 端点索引 CP 持久实例；无 CP 投影时返回空表。 */
    private static TreeMap<Endpoint, PersistentInstance> indexPersistentInstances(
            CpServiceProjection cpProjection) {
        TreeMap<Endpoint, PersistentInstance> map = new TreeMap<Endpoint, PersistentInstance>();
        if (cpProjection == null) {
            return map;
        }
        for (PersistentInstance instance : cpProjection.persistentInstances().values()) {
            map.put(new Endpoint(instance.key().host(), instance.key().port()), instance);
        }
        return map;
    }

    /** 收集某实例全部健康 overlay 记录并收敛为单一健康状态，无记录默认 HEALTHY。 */
    private static HealthStatus resolveHealth(InternalApSnapshot internal, InstanceKey key) {
        List<HealthRecord> records = new ArrayList<HealthRecord>();
        for (Map.Entry<HealthKey, HealthRecord> entry : internal.health().entries()) {
            if (entry.getValue().instanceKey().equals(key)) {
                records.add(entry.getValue());
            }
        }
        return HealthConvergence.resolve(records, HealthStatus.HEALTHY);
    }

    /** 空值优先回退工具：CP 侧字段非空时覆盖 AP 侧字段。 */
    private static String preferNonEmpty(String preferred, String fallback) {
        if (preferred != null && !preferred.isEmpty()) {
            return preferred;
        }
        return fallback == null ? "" : fallback;
    }

    /**
     * 计算视图摘要：按服务键、二元组版本、服务策略、实例顺序与全部投影字段拼接后取 SHA-256。
     * metadata/labels 来自有序 Map，因此摘要确定可复现。
     */
    private static String digest(InternalApSnapshot internal, long cpRev, ClientServicePolicy policy,
                                 List<ClientInstanceView> views) {
        StringBuilder sb = new StringBuilder();
        sb.append(internal.serviceKey()).append('|').append(internal.apRev()).append('|').append(cpRev);
        // 服务策略纳入摘要：权重/标签/启用位变化必须改变摘要，供客户端校验视图一致性。
        sb.append("|policy|").append(policy.enabled()).append('|').append(policy.defaultWeight());
        for (Map.Entry<String, String> label : policy.labels().entrySet()) {
            sb.append('|').append(label.getKey()).append('=').append(label.getValue());
        }
        for (ClientInstanceView view : views) {
            sb.append('|').append(view.key()).append('|').append(view.instanceId()).append('|')
                    .append(view.durability()).append('|').append(view.health()).append('|')
                    .append(view.weight()).append('|').append(view.enabled()).append('|')
                    .append(view.protocol()).append('|').append(view.zone()).append('|')
                    .append(view.region()).append('|').append(view.version()).append('|')
                    .append(view.cluster()).append('|')
                    .append(view.ephemeralAlive());
            for (Map.Entry<String, String> meta : view.metadata().entrySet()) {
                sb.append('|').append(meta.getKey()).append('=').append(meta.getValue());
            }
        }
        return StableSerializer.sha256Hex(sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 端点键（host + port）：AP 与 CP 两侧自然键的服务标识口径不同，合并时用端点唯一对齐。
     */
    private static final class Endpoint implements Comparable<Endpoint> {
        /** 主机地址（IP 或域名）。 */
        private final String host;
        /** 端口。 */
        private final int port;

        /** 构造端点键。 */
        Endpoint(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override
        public int compareTo(Endpoint other) {
            int cmp = host.compareTo(other.host);
            return cmp != 0 ? cmp : Integer.compare(port, other.port);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Endpoint)) {
                return false;
            }
            Endpoint that = (Endpoint) o;
            return port == that.port && host.equals(that.host);
        }

        @Override
        public int hashCode() {
            return 31 * host.hashCode() + port;
        }
    }
}

