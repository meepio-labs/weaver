package com.meepio.middleware.weaver.ap.model.change;

/**
 * AP 源变更流的事件类型：只覆盖“状态迁移”事件。
 * <p>
 * 关键约束：心跳续租不是状态迁移，不分配 {@code seq}、不产生 {@link ChangeEvent}；
 * 只有注册、删除、元数据变更、健康翻转才会进入源变更日志并递增 seq。
 * 健康变更被拆成独立类型，与实例生命周期解耦，便于只对健康翻转做定向扩散。
 */
public enum ChangeType {
    /** 新实例注册（或同端点内容变化后以新事件覆盖注册）。 */
    REGISTER,
    /** 实例删除（注销、会话过期、条件删除或源驱逐），会生成墓碑。 */
    DEREGISTER,
    /** 实例元数据变更（端点内属性、版本等变更，不涉及生命周期加入/退出）。 */
    METADATA_UPDATE,
    /** 健康状态翻转（健康 ↔ 不健康的稳定态之间切换），不属于实例生命周期。 */
    HEALTH_STATUS
}
