package com.meepio.middleware.weaver.ap.core.session;

/**
 * 会话 ID 与 resumeToken 的可注入生成器。
 * <p>
 * 把随机性抽成接口是为了让会话恢复、token 轮换等状态机逻辑可以用确定性桩测试，
 * 生产实现见 {@link UuidIdGenerator}。
 */
public interface IdGenerator {
    /** 生成新的会话 ID。 */
    String newSessionId();

    /** 生成新的断线重连 token（每次成功 resume 后都必须轮换）。 */
    String newResumeToken();
}
