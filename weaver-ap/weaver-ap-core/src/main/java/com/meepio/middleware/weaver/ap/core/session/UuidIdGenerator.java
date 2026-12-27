package com.meepio.middleware.weaver.ap.core.session;

import java.util.UUID;

/**
 * 基于 {@link UUID#randomUUID()} 的生产级 ID 生成器。
 * 无状态、线程安全，通过单例常量 {@link #INSTANCE} 复用，避免无意义重复创建。
 */
public final class UuidIdGenerator implements IdGenerator {
    /** 全局共享单例。 */
    public static final UuidIdGenerator INSTANCE = new UuidIdGenerator();

    /** 生成随机 UUID 作为会话 ID。 */
    @Override
    public String newSessionId() {
        return UUID.randomUUID().toString();
    }

    /** 生成随机 UUID 作为断线重连 token。 */
    @Override
    public String newResumeToken() {
        return UUID.randomUUID().toString();
    }
}
