package com.meepio.middleware.weaver.sdk.support;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SDK 后台线程命名工厂：统一线程名前缀，便于线程 dump 与监控定位。
 *
 * <p>不依赖服务端 {@code weaver-runtime} 模块，保持 SDK 可独立引入；所有线程设为守护线程，
 * 避免业务忘记关闭客户端时阻塞 JVM 退出（但业务仍应显式调用 {@code close()} 释放连接）。</p>
 */
public final class SdkThreadFactory implements ThreadFactory {
    /** 线程名前缀，如 {@code weaver-sdk-timer}。 */
    private final String prefix;
    /** 线程编号计数器，保证同前缀线程名唯一。 */
    private final AtomicInteger counter = new AtomicInteger(1);

    /**
     * 构造线程工厂。
     *
     * @param prefix 线程名前缀，不能为空
     */
    public SdkThreadFactory(String prefix) {
        if (prefix == null || prefix.trim().isEmpty()) {
            throw new IllegalArgumentException("prefix must not be blank");
        }
        this.prefix = prefix;
    }

    /** 创建命名守护线程，命名格式 {@code prefix-N}。 */
    @Override
    public Thread newThread(Runnable runnable) {
        Thread thread = new Thread(runnable, prefix + "-" + counter.getAndIncrement());
        thread.setDaemon(true);
        return thread;
    }
}
