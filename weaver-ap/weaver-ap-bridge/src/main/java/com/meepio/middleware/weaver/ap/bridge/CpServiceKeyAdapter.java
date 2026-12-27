package com.meepio.middleware.weaver.ap.bridge;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.Objects;

/**
 * AP {@link ServiceKey} 与 CP {@link CpServiceKey} 之间的目录适配工具。
 *
 * <p>为什么需要适配：AP 侧 cluster 必填且默认值为 {@code "default"}；CP 侧 cluster 允许空串且
 * 空串表示默认分组（历史约定）。两侧在合并视图汇合时必须按同一套口径匹配，否则同一服务的
 * CP 持久实例/策略会查不到，或与 AP 服务错配。</p>
 *
 * <p>匹配规则（与 CP 服务目录查询保持一致）：</p>
 * <ol>
 *   <li>先用 AP 侧的 cluster 精确查找同名 CP 服务投影；</li>
 *   <li>若 AP cluster 为默认值 {@code "default"} 且未命中，再回退查找 CP 空 cluster 投影；</li>
 *   <li>仍未命中时返回 {@link CpServiceProjection#empty(CpServiceKey)}（cpRev=0、无持久实例、无策略），
 *       调用方无需判空。</li>
 * </ol>
 *
 * <p>工具类，无状态、线程安全。</p>
 */
public final class CpServiceKeyAdapter {
    /** AP 侧默认集群名；与 {@code ServiceKey} 默认值保持一致。 */
    private static final String AP_DEFAULT_CLUSTER = "default";

    /** 工具类，禁止实例化。 */
    private CpServiceKeyAdapter() {
    }

    /**
     * CP 服务键 → AP 服务键：CP 空 cluster 归一化为 AP 默认集群 {@code "default"}。
     *
     * @param cpKey CP 服务键，不能为空
     * @return 对应的 AP 服务键
     */
    public static ServiceKey toApKey(CpServiceKey cpKey) {
        Objects.requireNonNull(cpKey, "cpKey");
        String cluster = cpKey.cluster().isEmpty() ? AP_DEFAULT_CLUSTER : cpKey.cluster();
        return ServiceKey.of(cpKey.namespace(), cpKey.serviceName(), cluster);
    }

    /**
     * AP 服务键 → CP 服务键：AP 默认集群 {@code "default"} 归一化为 CP 空 cluster。
     *
     * @param apKey AP 服务键，不能为空
     * @return 对应的 CP 服务键
     */
    public static CpServiceKey toCpKey(ServiceKey apKey) {
        Objects.requireNonNull(apKey, "apKey");
        String cluster = AP_DEFAULT_CLUSTER.equals(apKey.cluster()) ? "" : apKey.cluster();
        return CpServiceKey.of(apKey.namespace(), apKey.serviceName(), cluster);
    }

    /**
     * 在 CP 视图状态中查找 AP 服务对应的 CP 投影（先显式 cluster 精确匹配，默认集群回退空 cluster）。
     *
     * @param state   CP 不可变视图状态，不能为空
     * @param apKey   AP 服务键，不能为空
     * @return CP 服务投影；未命中时返回 cpRev=0 的空投影（非 null）
     */
    public static CpServiceProjection lookup(CpViewState state, ServiceKey apKey) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(apKey, "apKey");
        // 1. 按 AP cluster 精确匹配（兼容显式配置 cluster="default" 的 CP 服务）。
        CpServiceKey exact = CpServiceKey.of(apKey.namespace(), apKey.serviceName(), apKey.cluster());
        CpServiceProjection projection = state.services().get(exact);
        if (projection != null) {
            return projection;
        }
        // 2. AP 默认集群回退匹配 CP 默认（空 cluster）投影。
        if (AP_DEFAULT_CLUSTER.equals(apKey.cluster())) {
            projection = state.services().get(CpServiceKey.of(apKey.namespace(), apKey.serviceName(), ""));
            if (projection != null) {
                return projection;
            }
        }
        // 3. 未命中返回空投影，调用方可无判空地读取 cpRev=0 与空策略。
        return CpServiceProjection.empty(exact);
    }
}
