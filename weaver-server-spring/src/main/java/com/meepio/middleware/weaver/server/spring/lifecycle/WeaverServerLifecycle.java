package com.meepio.middleware.weaver.server.spring.lifecycle;

import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.spring.config.WeaverServerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.Objects;

/**
 * 把 {@link DiscoveryNodeServer} 的启动/停止绑定到 Spring 容器生命周期（{@link SmartLifecycle}）。
 *
 * <p>关键语义：</p>
 * <ul>
 *   <li><b>启动顺序</b>：phase 取 {@code SmartLifecycle.DEFAULT_PHASE - 1000}（低于 SDK 客户端默认 phase），
 *       确保同一 Spring Boot 应用同时嵌入服务端和 SDK 客户端时，Discovery Node 先完成端口绑定再启动客户端；</li>
 *   <li><b>幂等启停</b>：start/stop 通过锁保护运行态，重复调用不重复启停；启动失败不置运行态并向上抛出异常；</li>
 *   <li><b>优雅关闭</b>：容器关闭时调用 {@link DiscoveryNodeServer#stop()} 释放 gRPC、CP、管理 HTTP、推送与调度资源；</li>
 *   <li><b>auto-startup</b>：配置 {@code weaver.server.auto-startup=false} 时容器不自动启动，业务可手工调用本 Bean。</li>
 * </ul>
 *
 * <p>仅使用 Spring Framework 5.3 与 6.x 共有的 {@link SmartLifecycle} 稳定 API，因此同一份字节码可同时被
 * Spring Boot 2 与 Spring Boot 3 starter 复用。</p>
 *
 * @since 0.1.0
 */
public class WeaverServerLifecycle implements SmartLifecycle {
    /** 生命周期日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverServerLifecycle.class);
    /** 服务端生命周期 phase：低于 SDK 客户端默认 phase，保证先启服务端再启客户端。 */
    private static final int SERVER_PHASE = SmartLifecycle.DEFAULT_PHASE - 1000;

    /** 受管的 Discovery Node 服务实例。 */
    private final DiscoveryNodeServer server;
    /** 服务端配置（读取 auto-startup）。 */
    private final WeaverServerProperties properties;
    /** 生命周期锁：串行化并发 start/stop，避免重复启动/关闭。 */
    private final Object lifecycleLock = new Object();
    /** 当前是否运行；仅在生命周期锁内读写。 */
    private boolean running;

    /**
     * 构造生命周期绑定。
     *
     * @param server     已构造但尚未启动的 Discovery Node，不能为空
     * @param properties 服务端配置，不能为空
     */
    public WeaverServerLifecycle(DiscoveryNodeServer server, WeaverServerProperties properties) {
        this.server = Objects.requireNonNull(server, "server");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    /**
     * 容器启动回调：启动 Discovery Node；失败时保持停止状态并原样抛出异常，避免半启动进程继续运行。
     */
    @Override
    public void start() {
        synchronized (lifecycleLock) {
            if (running) {
                return;
            }
            server.start();
            running = true;
            LOGGER.info("Weaver server lifecycle started: nodeId={}, grpcPort={}, adminPort={}",
                    properties.getNodeId(), server.port(), server.adminPort());
        }
    }

    /** 容器停止回调：停止 Discovery Node 并重置运行态；重复调用幂等。 */
    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            if (!running) {
                return;
            }
            try {
                server.stop();
            } finally {
                running = false;
            }
        }
    }

    /**
     * 带回调的停止方法（SmartLifecycle 契约）：无论停止是否抛异常都触发回调，避免容器关闭卡住。
     *
     * @param callback 停止完成回调，不能为空
     */
    @Override
    public void stop(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    /** @return 服务端是否处于运行态 */
    @Override
    public boolean isRunning() {
        synchronized (lifecycleLock) {
            return running;
        }
    }

    /** @return 是否随容器自动启动，由 {@code weaver.server.auto-startup} 控制 */
    @Override
    public boolean isAutoStartup() {
        return properties.isAutoStartup();
    }

    /** @return 生命周期 phase 值 */
    @Override
    public int getPhase() {
        return SERVER_PHASE;
    }

    /** @return 受管的 Discovery Node 实例（便于测试或业务读取实际端口） */
    public DiscoveryNodeServer server() {
        return server;
    }
}
