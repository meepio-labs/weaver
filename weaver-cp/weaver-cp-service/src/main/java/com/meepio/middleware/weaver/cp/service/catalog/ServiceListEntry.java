package com.meepio.middleware.weaver.cp.service.catalog;

import java.util.Objects;

/**
 * 服务目录中的单条服务摘要：服务引用 + AP 版本 + CP 版本。
 *
 * <p>语义：</p>
 * <ul>
 *   <li>{@code apRev}：AP 侧该服务当前版本，服务仅存在 CP 侧时为 0；</li>
 *   <li>{@code cpRev}：CP 侧该服务当前投影版本，服务仅存在 AP 侧时为 0。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class ServiceListEntry {
    /** 统一服务引用，不能为空。 */
    private final ServiceRef ref;
    /** AP 版本，非负。 */
    private final long apRev;
    /** CP 版本，非负。 */
    private final long cpRev;

    private ServiceListEntry(ServiceRef ref, long apRev, long cpRev) {
        this.ref = Objects.requireNonNull(ref, "ref");
        if (apRev < 0L) {
            throw new IllegalArgumentException("apRev must not be negative: " + apRev);
        }
        if (cpRev < 0L) {
            throw new IllegalArgumentException("cpRev must not be negative: " + cpRev);
        }
        this.apRev = apRev;
        this.cpRev = cpRev;
    }

    /**
     * 构造服务摘要。
     *
     * @param ref   服务引用，不能为空
     * @param apRev AP 版本，不能为负（不存在时传 0）
     * @param cpRev CP 版本，不能为负（不存在时传 0）
     * @return 不可变服务摘要
     */
    public static ServiceListEntry of(ServiceRef ref, long apRev, long cpRev) {
        return new ServiceListEntry(ref, apRev, cpRev);
    }

    /** @return 服务引用 */
    public ServiceRef ref() {
        return ref;
    }

    /** @return AP 版本（未存在时为 0） */
    public long apRev() {
        return apRev;
    }

    /** @return CP 版本（未存在时为 0） */
    public long cpRev() {
        return cpRev;
    }
}
