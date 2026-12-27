package com.meepio.middleware.weaver.server.admin.instance;

import com.meepio.middleware.weaver.server.admin.query.InstanceQuery;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;

/**
 * 实例查询端口：由服务端组合根把本地 AP 账本与 CP 投影适配为管理视图。
 *
 * <p>实现约束：</p>
 * <ul>
 *   <li>只读、无副作用；查询时不得修改 AP 状态、健康 overlay 或 CP 投影；</li>
 *   <li>列表必须按稳定顺序（host、port 字典序）排序后分页，禁止无界返回；</li>
 *   <li>{@link InstanceViewMode#CLIENT_MERGED} 模式必须复用客户端合并视图口径（过滤墓碑、合并 CP 持久实例），
 *       {@link InstanceViewMode#INTERNAL_DEBUG} 模式返回 AP 内部账本视图并可包含墓碑；</li>
 *   <li>实现必须线程安全，不得在管理请求线程内阻塞等待数据面锁。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public interface InstanceQueryPort {
    /**
     * 分页查询指定服务下的实例视图。
     *
     * @param query 查询条件（服务、是否含墓碑、分页），不能为空
     * @param mode  视图模式，不能为空
     * @return 当前页实例视图
     */
    PageResult<InstanceView> list(InstanceQuery query, InstanceViewMode mode);

    /**
     * 查询单个实例视图。
     *
     * @param service 服务标识，不能为空
     * @param host    实例主机，不能为空
     * @param port    实例端口
     * @param mode    视图模式，不能为空
     * @return 实例视图；不存在时返回 {@code null}（由 HTTP 层映射为 404）
     */
    InstanceView describe(ServiceId service, String host, int port, InstanceViewMode mode);
}
