package com.meepio.middleware.weaver.ap.model.session;

/**
 * 会话状态机（客户端接入会话，承载临时实例的续租生命周期）。
 * <p>
 * 迁移路径：{@code ACTIVE → DISCONNECTED → ACTIVE}（宽限期内重连恢复），
 * 或 {@code ACTIVE/DISCONNECTED → CLOSED}（主动关闭或宽限期超时清理完成）。
 * 只有 ACTIVE 会话允许绑定新实例；DISCONNECTED 仅保留实例等待重连。
 */
public enum SessionState {
    /** 会话在线且可承载注册、心跳与实例绑定。 */
    ACTIVE,
    /** 会话连接已断开，处于下线宽限期内，实例尚未清理。 */
    DISCONNECTED,
    /** 会话已终结，其下临时实例已按条件删除并生成墓碑。 */
    CLOSED
}
