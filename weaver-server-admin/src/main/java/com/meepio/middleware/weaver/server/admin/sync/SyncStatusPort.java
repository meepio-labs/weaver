package com.meepio.middleware.weaver.server.admin.sync;

import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;

/**
 * 集群同步状态只读端口：由服务端组合根适配 AP anchor 向量与同步协调器状态。
 *
 * <p>实现约束：只读、无副作用、线程安全；列表按 (sourceNodeId, service) 稳定排序后强制分页。</p>
 *
 * @since 0.1.0
 */
public interface SyncStatusPort {
    /**
     * 分页查询同步状态列表。
     *
     * @param page 分页参数，不能为空
     * @return 当前页同步状态
     */
    PageResult<SyncStatusView> list(PageRequest page);

    /**
     * 查询指定 source + service 的同步状态。
     *
     * @param sourceNodeId 源节点 ID，不能为空
     * @param service      服务标识，不能为空
     * @return 同步状态；既无 anchor 也无同步状态记录时返回 {@code null}
     */
    SyncStatusView status(String sourceNodeId, ServiceId service);
}
