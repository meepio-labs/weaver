package com.meepio.middleware.weaver.ap.model.health;

/**
 * 实例健康状态（只存在于 AP 侧 overlay，永远不进入 Raft 共识）。
 * <ul>
 *   <li>{@link #HEALTHY}：探测判定实例可用，或尚无失败证据时的默认健康态；</li>
 *   <li>{@link #UNHEALTHY}：探测节点明确判定实例不可用，会折算为下发视图中的不健康标记；</li>
 *   <li>{@link #UNKNOWN}：尚未获得任何探测结论，区别于“已知不健康”，用于慢启动与接管窗口。</li>
 * </ul>
 * 注意：健康状态变更只允许在状态发生翻转时生成 {@code ChangeType.HEALTH_STATUS} 事件，
 * 持续探测得到相同结论不会产生变更流。
 */
public enum HealthStatus {
    /** 实例健康，可正常承接流量。 */
    HEALTHY,
    /** 实例不健康，业务 SDK 应将其摘除或降权。 */
    UNHEALTHY,
    /** 尚无探测结论（探测节点刚接管、或实例刚注册尚未完成首次探测）。 */
    UNKNOWN
}
