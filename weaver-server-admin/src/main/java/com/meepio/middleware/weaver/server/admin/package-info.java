/**
 * Weaver 运维管理后台 HTTP 适配层（{@code weaver-server-admin}）。
 *
 * <p>本包是管理平面的协议边界：只负责 HTTP 协议处理、鉴权、权限校验、审计、限流、JSON 编解码、
 * 统一错误映射与调用编排，<b>不持有任何 AP/CP 状态，也不实现注册中心领域规则</b>（设计 §12.3 / §12.4 / §20.1.1）。</p>
 *
 * <p>数据访问一律通过领域 ports（{@link com.meepio.middleware.weaver.server.admin.AdminPorts}）注入，
 * 由服务端组合根（{@code weaver-server}）负责把 AP/CP/成员/同步/推送/指标视图适配到 ports，
 * 保证管理面停止、限流或异常时不影响数据面注册、心跳、同步与 Raft。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin;
