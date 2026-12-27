package com.meepio.middleware.weaver.cp.model.command;

/**
 * CP 写命令的操作类型集合（M2 基础范围）。
 *
 * <p>枚举序号参与确定性日志编解码与状态机分支判断，新增/调整操作类型必须评估兼容性，
 * 并在协议评审中同步更新。删除类操作在后续批次按需补充，避免一次引入未使用的分支。</p>
 */
public enum CpOperation {
    /** 写入/更新命名空间配置。 */
    PUT_NAMESPACE,
    /** 写入/更新持久实例（创建或修改权重、元数据等）。 */
    PUT_PERSISTENT_INSTANCE,
    /** 删除持久实例。 */
    DELETE_PERSISTENT_INSTANCE,
    /** 写入/更新服务级策略（默认权重、灰度/熔断属性）。 */
    PUT_SERVICE_POLICY,
    /** 写入/更新 ACL 条目。 */
    PUT_ACL_ENTRY,
    /** 写入/更新配额策略。 */
    PUT_QUOTA_POLICY,
    /** 写入/更新服务级主动健康探测策略（探测结果仍只走 AP 健康 overlay，不进 Raft）。 */
    PUT_PROBE_POLICY
}
