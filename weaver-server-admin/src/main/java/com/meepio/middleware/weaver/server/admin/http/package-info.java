/**
 * 管理 HTTP 传输适配包（{@code weaver-server-admin} 的协议边界）。
 *
 * <p>职责：基于 JDK 8 自带的 {@code com.sun.net.httpserver.HttpServer} 提供 {@code /weaver/admin/v1/*}
 * 管理接口，集中处理请求解析、鉴权、角色校验、限流、审计、JSON 编解码、统一响应信封与错误码到
 * HTTP 状态码的映射。本包不持有 AP/CP 状态，也不实现注册中心领域规则，所有数据访问都通过
 * {@code com.meepio.middleware.weaver.server.admin.*} 下的只读端口与 CP 端口完成（设计 §12.3 / §12.4）。</p>
 *
 * <p>安全边界：</p>
 * <ul>
 *   <li>除鉴权失败等极早期错误外，管理接口统一先认证再做路由匹配，避免未认证探测路由；</li>
 *   <li>操作人身份只取自认证后的 {@code AdminPrincipal}，不信任请求体中的 {@code principal} 字段；</li>
 *   <li>请求体大小、分页大小、列表长度都有上限，禁止一次拉全量；</li>
 *   <li>HTTP 状态码唯一由 {@code ErrorCode} 派生（{@link com.meepio.middleware.weaver.server.admin.http.HttpErrorMapper}），
 *       适配层不得自造状态码。</li>
 * </ul>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin.http;
