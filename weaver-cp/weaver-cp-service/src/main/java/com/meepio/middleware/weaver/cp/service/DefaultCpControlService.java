package com.meepio.middleware.weaver.cp.service;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.raft.node.CpRaftNode;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceCatalogService;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceCatalogSource;
import com.meepio.middleware.weaver.cp.service.read.CpReadService;
import com.meepio.middleware.weaver.cp.service.write.CpWriteService;
import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.Objects;

/**
 * {@link CpControlService} 默认实现：组合写服务、读服务与服务目录服务，本身不承载业务逻辑。
 *
 * <p>分层职责：</p>
 * <ul>
 *   <li>{@link CpWriteService}：操作解析、规范载荷/摘要校验、提案 Raft；</li>
 *   <li>{@link CpReadService}：查询解析、一致性读屏障、投影编码；</li>
 *   <li>{@link ServiceCatalogService}：AP/CP 服务目录合并与游标分页。</li>
 * </ul>
 *
 * <p>线程安全：依赖的三个服务均为无状态/线程安全对象，可并发调用。</p>
 */
public final class DefaultCpControlService implements CpControlService {
    /** 写服务。 */
    private final CpWriteService writeService;
    /** 读服务。 */
    private final CpReadService readService;
    /** 服务目录服务。 */
    private final ServiceCatalogService catalogService;

    /**
     * 组装 CP 控制面服务。
     *
     * @param raftNode     CP Raft 节点，不能为空
     * @param config       注册中心配置，不能为空
     * @param clock        Leader 侧时间源，不能为空
     * @param catalogSource AP 服务目录数据源，不能为空
     */
    public DefaultCpControlService(CpRaftNode raftNode, RegistryConfig config, Clock clock,
                                   ServiceCatalogSource catalogSource) {
        Objects.requireNonNull(raftNode, "raftNode");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(catalogSource, "catalogSource");
        this.writeService = new CpWriteService(raftNode, clock);
        this.readService = new CpReadService(raftNode, config);
        this.catalogService = new ServiceCatalogService(catalogSource, raftNode.projectionCache());
    }

    /** 委托 {@link CpWriteService#write(CpWriteInput)}。 */
    @Override
    public CpWriteOutcome write(CpWriteInput input) {
        return writeService.write(input);
    }

    /** 委托 {@link CpReadService#read(CpReadInput)}。 */
    @Override
    public CpReadOutcome read(CpReadInput input) {
        return readService.read(input);
    }

    /** 委托 {@link ServiceCatalogService#list(ListServicesQuery)}。 */
    @Override
    public ListServicesPage listServices(ListServicesQuery query) {
        return catalogService.list(query);
    }
}
