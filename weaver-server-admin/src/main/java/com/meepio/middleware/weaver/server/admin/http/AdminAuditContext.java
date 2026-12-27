package com.meepio.middleware.weaver.server.admin.http;

/**
 * 写路由处理过程中收集的审计上下文：处理器解析请求体时回填操作目标 / 原因 / 确认标记，
 * 由 {@link AdminDispatcher} 在写路由结束后统一写入审计记录。
 *
 * <p>只读路由传入空上下文；该对象不跨请求共享，无需线程安全保证。</p>
 *
 * @since 0.1.0
 */
final class AdminAuditContext {
    /** 操作目标描述（默认空串）。 */
    String target = "";
    /** 操作原因（默认空串）。 */
    String reason = "";
    /** 是否显式二次确认（默认 false）。 */
    boolean confirm;
}
