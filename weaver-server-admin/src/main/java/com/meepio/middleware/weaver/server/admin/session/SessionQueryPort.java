package com.meepio.middleware.weaver.server.admin.session;

import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;

/**
 * 会话查询端口：由服务端组合根把本地会话表投影为脱敏视图。
 *
 * <p>实现约束：只读、线程安全；必须按 sessionId 稳定排序后分页；永不返回 resumeToken。</p>
 *
 * @since 0.1.0
 */
public interface SessionQueryPort {
    /**
     * 分页查询当前节点会话。
     *
     * @param page 分页参数，不能为空
     * @return 当前页会话视图
     */
    PageResult<SessionView> list(PageRequest page);

    /**
     * 查询单个会话。
     *
     * @param sessionId 会话 ID，不能为空
     * @return 会话视图；不存在时返回 {@code null}
     */
    SessionView describe(String sessionId);
}
