/**
 * 主动健康探测子系统（M3 基础实现）：负责探测策略建模、探测节点 rendezvous hash 指派、
 * TCP/HTTP(S) 探测执行、失败/成功阈值防抖、接管保持最后状态与探测指标。
 *
 * <p>职责边界：</p>
 * <ul>
 *   <li>探测结果只写 AP 健康 overlay（{@code ApEngine.probeHealth}），不写 CP、不进 Raft；</li>
 *   <li>探测只改变健康状态，不删除实例；实例生命周期仍由会话/TTL/注销/CP 写控制；</li>
 *   <li>多探测节点重叠时依赖 AP 健康 overlay 的 HLC + healthSourceNodeId tie-break 收敛规则；</li>
 *   <li>无 ALIVE 探测节点时保持最后已知状态，不批量置 UNHEALTHY。</li>
 * </ul>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.probe;
