package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.session.SessionInfo;

/**
 * Hello / Resume 握手结果。
 * <p>
 * 协议硬约束：resume 失败不返回 {@code SESSION_NOT_FOUND}，而是走统一成功语义——
 * 服务端直接新建会话并返回 {@code resumed=false}，SDK 无需为“续租失败”单独写错误分支，
 * 只需按 {@code resumed} 标记判断是否需要重新注册临时实例。
 */
public final class HelloResult {
    /** 本次握手对应的会话视图：可能是恢复的旧会话，也可能是新建会话。 */
    private final SessionInfo session;
    /** true 表示成功恢复旧会话；false 表示 resume 失败后新建会话（整体 code 仍为 OK）。 */
    private final boolean resumed;

    /** 不可变结果构造。 */
    public HelloResult(SessionInfo session, boolean resumed) {
        this.session = session;
        this.resumed = resumed;
    }

    /** 返回会话视图。 */
    public SessionInfo session() {
        return session;
    }

    /** 返回是否成功恢复旧会话。 */
    public boolean resumed() {
        return resumed;
    }
}
