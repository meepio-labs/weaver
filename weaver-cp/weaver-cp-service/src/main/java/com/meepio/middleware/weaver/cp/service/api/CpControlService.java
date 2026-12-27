package com.meepio.middleware.weaver.cp.service.api;

import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;

/**
 * CP 控制面服务门面：聚合写入、一致性读与服务目录查询三类能力。
 *
 * <p>本接口是 gRPC/HTTP 适配层的唯一业务入口：适配层只做协议字段映射与错误转换，
 * 不在协议层编写业务校验规则（对齐设计 §20.1.1 服务端分层约束）。</p>
 *
 * <p>异常约定：</p>
 * <ul>
 *   <li>参数/语法非法：{@code RegistryException(INVALID_ARGUMENT)}，不重试；</li>
 *   <li>共识层不可用/非 Leader/超时：{@code RegistryException} 携带权威错误码，可重试；</li>
 *   <li>业务失败（写冲突、幂等冲突等）：通过出参中的业务结果表达，不抛异常。</li>
 * </ul>
 *
 * <p>线程安全：实现必须支持多线程并发调用。</p>
 */
public interface CpControlService {
    /**
     * 执行一次 CP 写：解码并校验载荷、计算请求摘要、调用 Raft 提案并返回状态机结果。
     *
     * @param input 写入入参，不能为空
     * @return 写结果（含是否幂等重放）
     */
    CpWriteOutcome write(CpWriteInput input);

    /**
     * 按请求的读一致性模式执行 CP 查询。
     *
     * @param input 读取入参，不能为空
     * @return 查询结果与生效读模式
     */
    CpReadOutcome read(CpReadInput input);

    /**
     * 分页查询服务目录：合并 AP 活跃服务与 CP 投影服务，返回每个服务的 {@code (apRev, cpRev)}。
     *
     * @param query 查询条件（命名空间、前缀、分页大小、页令牌），不能为空
     * @return 当前页结果与下一页令牌
     */
    ListServicesPage listServices(ListServicesQuery query);
}

