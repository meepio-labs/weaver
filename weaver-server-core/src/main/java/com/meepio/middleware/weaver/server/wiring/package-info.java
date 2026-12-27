/**
 * 服务端组合根装配层（wiring）：把 AP/CP/推送/集群运行时适配为管理面端口 {@code AdminPorts} 与 CP 管理端口。
 *
 * <p>职责边界：</p>
 * <ul>
 *   <li>只做协议字段映射、只读快照投影与装配，不实现 AP/CP 状态机业务规则；</li>
 *   <li>所有查询适配器必须保证只读无副作用（不创建 AP 服务状态、不修改 CP 投影、不触发推送 flush）；</li>
 *   <li>管理视图与数据面内部模型解耦，安全红线（永不输出 resumeToken、合并视图不泄漏内部字段）在此层落地；</li>
 *   <li>能力未启用（未启用 CP、单节点无同步运行时）时对应端口保持 null，由管理 HTTP 层返回 UNSUPPORTED。</li>
 * </ul>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.wiring;
