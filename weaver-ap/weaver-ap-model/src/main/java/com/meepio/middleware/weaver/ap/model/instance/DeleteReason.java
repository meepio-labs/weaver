package com.meepio.middleware.weaver.ap.model.instance;

/**
 * 实例删除墓碑的原因分类，用于审计、排查与客户端行为判断。
 */
public enum DeleteReason {
    /** 非删除记录（活实例）的默认占位值。 */
    NONE,
    /** 客户端显式调用注销。 */
    CLIENT_DEREGISTER,
    /** 客户端正常关闭会话/流时清理。 */
    CLIENT_CLOSE,
    /** 断连宽限期（默认 3s）超时，fast path 条件删除。 */
    SESSION_GRACE_EXPIRED,
    /** 会话 TTL（默认 15s）超时，slow path 兜底条件删除。 */
    SESSION_TTL_EXPIRED,
    /** 源节点被判定 DEAD，源下线宽限期后驱逐其临时实例。 */
    SOURCE_DOWN,
    /** 管理端受控操作删除。 */
    ADMIN
}
