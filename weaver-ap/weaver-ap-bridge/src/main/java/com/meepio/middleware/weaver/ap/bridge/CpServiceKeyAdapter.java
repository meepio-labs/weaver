package com.meepio.middleware.weaver.ap.bridge;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.Objects;

/**
 * AP {@link ServiceKey} 与 CP {@link CpServiceKey} 之间的目录适配工具。
 *
 * <p>AP 与 CP 两侧服务键统一为三元组 {@code (namespace, group, serviceName)}，字段口径完全一致，
 * 适配只做类型转换与 CP 视图查找；cluster 已下沉为实例属性，不再参与服务键归一化。</p>
 *
 * <p>工具类，无状态、线程安全。</p>
 */
public final class CpServiceKeyAdapter {
    /** 工具类，禁止实例化。 */
    private CpServiceKeyAdapter() {
    }

    /**
     * CP 服务键 → AP 服务键。
     *
     * @param cpKey CP 服务键，不能为空
     * @return 对应的 AP 服务键
     */
    public static ServiceKey toApKey(CpServiceKey cpKey) {
        Objects.requireNonNull(cpKey, "cpKey");
        return ServiceKey.of(cpKey.namespace(), cpKey.group(), cpKey.serviceName());
    }

    /**
     * AP 服务键 → CP 服务键。
     *
     * @param apKey AP 服务键，不能为空
     * @return 对应的 CP 服务键
     */
    public static CpServiceKey toCpKey(ServiceKey apKey) {
        Objects.requireNonNull(apKey, "apKey");
        return CpServiceKey.of(apKey.namespace(), apKey.group(), apKey.serviceName());
    }

    /**
     * 在 CP 视图状态中查找 AP 服务对应的 CP 投影。
     *
     * @param state CP 不可变视图状态，不能为空
     * @param apKey AP 服务键，不能为空
     * @return CP 服务投影；未命中时返回 cpRev=0 的空投影（非 null）
     */
    public static CpServiceProjection lookup(CpViewState state, ServiceKey apKey) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(apKey, "apKey");
        CpServiceKey key = CpServiceKey.of(apKey.namespace(), apKey.group(), apKey.serviceName());
        CpServiceProjection projection = state.services().get(key);
        return projection == null ? CpServiceProjection.empty(key) : projection;
    }
}
