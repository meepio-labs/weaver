package com.meepio.middleware.weaver.cp.view.read;

/**
 * CP 读一致性等级（对齐设计 §8.5）。
 *
 * <p>默认强一致方案是 {@link #READ_INDEX}；{@link #LOCAL_CACHE_READ} 必须显式 opt-in；
 * {@link #LEASE_READ} 是可选开关且依赖集群时钟漂移有界，租约失效时自动降级为 ReadIndex。</p>
 */
public enum ConsistencyLevel {
    /** 线性一致读：获取 readIndex、确认领导权、等待本地 apply 追平后读取。默认模式。 */
    READ_INDEX,
    /** 本地缓存读：低延迟但存在传播窗口，适合高频查询与 ACL 缓存。 */
    LOCAL_CACHE_READ,
    /** 租约读：可选开关；依赖有界时钟漂移，租约失效/不确定时降级为 ReadIndex。 */
    LEASE_READ
}
