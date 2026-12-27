package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.session.SessionQueryPort;
import com.meepio.middleware.weaver.server.admin.session.SessionView;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * 会话查询只读端口适配器：把本地 AP 会话表投影为脱敏会话视图。
 *
 * <p>安全红线：领域对象 {@link SessionInfo} 携带 {@code resumeToken}，本适配器只显式拷贝
 * 白名单字段构造 {@link SessionView}，<strong>永不复制 resumeToken</strong>。会话列表按
 * {@code sessionId} 稳定排序后分页。</p>
 *
 * <p>线程安全：无内部可变状态；{@link ApEngine#sessions()} 返回快照列表，可安全遍历。</p>
 *
 * @since 0.1.0
 */
public final class AdminSessionQueryAdapter implements SessionQueryPort {
    /** 会话列表稳定顺序：按 sessionId 字典序。 */
    private static final Comparator<SessionView> SESSION_ID_ORDER = new Comparator<SessionView>() {
        @Override
        public int compare(SessionView left, SessionView right) {
            return left.sessionId().compareTo(right.sessionId());
        }
    };

    /** 本地 AP 引擎（会话表真相来源）。 */
    private final ApEngine engine;

    /**
     * 构造会话查询适配器。
     *
     * @param engine AP 引擎，不能为空
     */
    public AdminSessionQueryAdapter(ApEngine engine) {
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    /**
     * 分页查询当前节点会话。
     *
     * <p>流程：取引擎会话快照 → 逐条白名单投影为 {@link SessionView} → 按 sessionId 排序 → 分页。</p>
     *
     * @param page 分页参数，不能为空
     * @return 当前页会话视图
     */
    @Override
    public PageResult<SessionView> list(PageRequest page) {
        Objects.requireNonNull(page, "page");
        List<SessionInfo> sessions = engine.sessions();
        List<SessionView> views = new ArrayList<SessionView>(sessions.size());
        for (SessionInfo session : sessions) {
            views.add(toView(session));
        }
        Collections.sort(views, SESSION_ID_ORDER);
        return PageResult.slice(views, page);
    }

    /**
     * 查询单个会话。
     *
     * @param sessionId 会话 ID，不能为空或空白
     * @return 会话视图；不存在时返回 null
     */
    @Override
    public SessionView describe(String sessionId) {
        if (sessionId == null || sessionId.trim().isEmpty()) {
            throw new IllegalArgumentException("sessionId must not be empty");
        }
        SessionInfo info = engine.session(sessionId);
        return info == null ? null : toView(info);
    }

    /**
     * 白名单投影：仅拷贝会话标识、来源节点、状态与时间字段，不携带 resumeToken。
     *
     * @param info 领域会话信息，不能为空
     * @return 脱敏会话视图
     */
    private static SessionView toView(SessionInfo info) {
        return new SessionView(info.sessionId(), info.sourceNodeId(), info.epoch(), info.state().name(),
                info.createdAtMs(), info.lastHeartbeatMs(), info.disconnectedAtMs(), info.graceDeadlineMs());
    }
}
