package com.meepio.middleware.weaver.server.admin.audit;

import java.util.List;

/**
 * 管理面审计日志存储抽象。
 *
 * <p>首版使用有界内存实现（{@link InMemoryAdminAuditLog}）；后续接入持久审计存储时
 * 只需替换实现，路由与适配层无需改动。实现必须线程安全且非阻塞（写路径不能因审计阻塞
 * 管理请求处理线程），容量满时按最旧记录淘汰。</p>
 */
public interface AdminAuditLog {
    /**
     * 追加一条审计记录。
     *
     * @param record 审计记录，不能为空
     */
    void append(AdminAuditRecord record);

    /**
     * 查询最近的审计记录（按时间倒序，最新在前）。
     *
     * @param limit 最大返回条数，必须为正
     * @return 审计记录列表，永不为 null
     */
    List<AdminAuditRecord> latest(int limit);

    /**
     * 关闭审计存储并刷出缓冲（幂等）。
     *
     * <p>默认无操作；文件持久化实现会在此等待异步写线程排空队列并关闭文件，
     * 由管理 HTTP 服务停机流程调用，保证优雅停机不丢已受理审计记录。</p>
     */
    default void close() {
        // 默认内存实现无需释放资源。
    }
}

