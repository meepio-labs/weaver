package com.meepio.middleware.weaver.server.admin.cluster;

import java.util.List;

/**
 * 集群概览只读端口：由服务端组合根把 SWIM 成员视图、AP epoch 与 CP Raft 概况适配为管理视图。
 *
 * <p>约定：</p>
 * <ul>
 *   <li>只读、无副作用；不得触发成员探测、状态迁移或任何 epoch 变更；</li>
 *   <li>实现必须线程安全，且不得在管理请求线程内阻塞等待数据面锁；</li>
 *   <li>单节点模式（未启用集群）也必须返回可用概览，成员列表为本节点一条记录；</li>
 *   <li>未启用 CP 时 {@link ClusterOverview#raft()} 返回 {@code null}，不伪造 Raft 数据。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public interface ClusterPort {

    /**
     * 查询集群总览摘要。
     *
     * @return 集群概览，永不为 null
     */
    ClusterOverview overview();

    /**
     * 查询成员列表（按 nodeId 稳定排序）。
     *
     * @return 成员视图列表，永不为 null
     */
    List<MemberView> members();
}
