/**
 * CP 控制面管理转发端口（设计 §12.3 管理接口 / §20.1.1 管理 HTTP 薄适配层）。
 *
 * <p>职责边界：管理 HTTP 层只理解「操作名 + 结构化载荷 + 幂等键 + 主体」这一通用请求模型，
 * 不直接依赖 CP 状态机、Raft 节点或 CP 载荷编解码实现；真正的载荷规范编码、Raft 提案与
 * 一致性读全部由组合根（{@code weaver-server}）中的适配器委托给 {@code CpControlService}。</p>
 *
 * <p>安全约束：写请求的 {@code principal} 必须来自已认证的管理主体（由 HTTP 分发层注入），
 * 禁止信任请求体中的操作人字段。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin.cp;
