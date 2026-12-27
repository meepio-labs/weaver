package com.meepio.middleware.weaver.server.admin.service;

import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.query.ServiceQuery;

/**
 * 服务目录只读查询端口：由服务端组合根适配 AP 服务集合与 CP 投影后提供。
 *
 * <p>实现约束：</p>
 * <ul>
 *   <li>只读、无副作用；不得在查询时触发 AP 服务状态创建或 CP 写；</li>
 *   <li>必须返回稳定排序（按 namespace → serviceName → cluster），分页由适配层基于稳定排序切片；</li>
 *   <li>大服务/全量服务列表禁止一次性无界返回，管理端口本身只返回当前页。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public interface ServiceCatalogPort {
    /**
     * 按条件分页查询服务目录。
     *
     * @param query 查询条件（命名空间/前缀/分页），不能为空
     * @return 当前页服务摘要
     */
    PageResult<ServiceSummary> list(ServiceQuery query);

    /**
     * 查询单个服务摘要。
     *
     * @param service 服务标识，不能为空
     * @return 服务摘要；不存在时返回 {@code null}（由 HTTP 层映射为 404）
     */
    ServiceSummary describe(ServiceId service);
}
