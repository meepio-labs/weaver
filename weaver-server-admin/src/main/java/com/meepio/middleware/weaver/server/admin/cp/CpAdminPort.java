package com.meepio.middleware.weaver.server.admin.cp;

/**
 * CP 控制面管理转发端口：管理 HTTP 层访问 CP 写/读能力的唯一入口。
 *
 * <p>实现约定：</p>
 * <ul>
 *   <li>写请求必须委托 {@code CpControlService#write}，保留幂等键、请求摘要校验、Leader 侧校验与审计主体；</li>
 *   <li>读请求委托 {@code CpControlService#read}，读一致性等级由请求显式指定，默认 READ_INDEX；</li>
 *   <li>实现必须线程安全，不得缓存 CP 状态副本；</li>
 *   <li>CP 未启用时装配方不设置本端口（{@code AdminPorts#cp()} 为 null），对应路由返回 UNSUPPORTED。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public interface CpAdminPort {

    /**
     * 执行一次 CP 写请求。
     *
     * <p>流程：把结构化载荷规范编码为 CP 载荷字节 → 计算请求摘要 → 以已认证主体提交 Raft；
     * 业务失败（如幂等冲突）通过返回结果中的错误码表达，不抛异常；参数非法或共识层错误抛出
     * {@code RegistryException}，由 HTTP 分发层统一映射。</p>
     *
     * @param request 写请求，不能为空
     * @return 写结果，永不为 null
     */
    CpAdminWriteResult write(CpAdminWriteRequest request);

    /**
     * 执行一次 CP 查询请求。
     *
     * @param request 读请求，不能为空
     * @return 查询结果（载荷字节 + cpRev + 实际生效一致性等级），永不为 null
     */
    CpAdminReadResult read(CpAdminReadRequest request);
}
