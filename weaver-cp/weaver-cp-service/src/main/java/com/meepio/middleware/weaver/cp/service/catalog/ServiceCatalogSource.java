package com.meepio.middleware.weaver.cp.service.catalog;

import java.util.Collections;
import java.util.Set;

/**
 * 服务目录的 AP 数据源抽象。
 *
 * <p>依赖方向约束：{@code weaver-cp-service} 不依赖 AP 模块，由 {@code weaver-server}
 * 用 AP 引擎做适配注入，避免 CP 服务层反向依赖 AP 内部状态。</p>
 *
 * <p>实现方约定：</p>
 * <ul>
 *   <li>{@link #serviceRefs()} 返回当前 AP 侧存在实例/变更日志的服务集合，
 *       每次调用返回只读快照，不能暴露内部可变集合；</li>
 *   <li>{@link #apRev(ServiceRef)} 返回该服务当前 AP 版本，服务不存在时返回 0，
 *       禁止返回负数。</li>
 * </ul>
 *
 * <p>线程安全：实现必须支持多线程并发调用。</p>
 */
public interface ServiceCatalogSource {
    /**
     * 返回 AP 侧当前全部服务引用（只读快照）。
     *
     * @return 服务引用集合，不为 null，可为空集
     */
    Set<ServiceRef> serviceRefs();

    /**
     * 返回指定服务的 AP 版本（per-service apRev）。
     *
     * @param ref 服务引用，不能为空
     * @return AP 版本；服务不存在时返回 0
     */
    long apRev(ServiceRef ref);

    /**
     * 空数据源：没有 AP 服务，仅用于未启用 AP 或测试场景。
     *
     * @return 始终返回空集合与 0 版本的只读实现
     */
    static ServiceCatalogSource empty() {
        return new ServiceCatalogSource() {
            @Override
            public Set<ServiceRef> serviceRefs() {
                return Collections.emptySet();
            }

            @Override
            public long apRev(ServiceRef ref) {
                return 0L;
            }
        };
    }
}
