package com.meepio.middleware.weaver.sdk.spring.lifecycle;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 把 {@link WeaverClient} 的生命周期绑定到 Spring 容器（{@link SmartLifecycle}）。
 *
 * <p><b>职责边界（对齐设计基线 §10.5）：</b></p>
 * <ul>
 *   <li>只做装配与启停绑定，不修改 SDK 核心语义，不替换 SDK 内部线程池/定时器；</li>
 *   <li>容器启动时调用 {@link #start()}：先 {@code client.start()} 建立会话，再按需执行显式配置的
 *       自动注册；任何一步失败都会关闭客户端并抛出明确异常，不静默降级；</li>
 *   <li>容器关闭时调用 {@link #stop()}：关闭客户端（发送显式 Close 帧、释放连接与后台线程），幂等；</li>
 *   <li>{@code isAutoStartup()} 由配置 {@code discovery.auto-startup} 决定：为 false 时容器不会自动启动，
 *       业务可在就绪后手工调用 bean 的 {@link #start()} / {@link #stop()}。</li>
 * </ul>
 *
 * <p>仅使用 Spring Framework 5.3 与 6.x 共有的 {@link SmartLifecycle} 稳定 API，
 * 因此同一份类字节码可同时被普通 Spring 5、Spring Boot 2（Spring 5）与 Spring Boot 3（Spring 6）使用。</p>
 */
public class WeaverClientLifecycle implements SmartLifecycle {
    /** 生命周期日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(WeaverClientLifecycle.class);

    /** 受管的 SDK 客户端。 */
    private final WeaverClient client;
    /** 启动后需要自动注册的实例列表（不可变；为空表示不自动注册）。 */
    private final List<InstanceRegistration> autoRegistrations;
    /** 是否随容器自动启动。 */
    private final boolean autoStartup;
    /** SmartLifecycle 阶段值，决定容器启停顺序。 */
    private final int phase;
    /** 启停互斥锁：保证并发调用 start/stop 时状态迁移串行、避免重复启动或重复关闭。 */
    private final Object lifecycleLock = new Object();
    /** 当前是否处于运行态；仅在生命周期锁内读写。 */
    private boolean running;

    /**
     * 从统一配置构造生命周期绑定（供普通 Spring 与 Boot starter 共用）。
     *
     * @param client 已构造但尚未启动的客户端，不能为 null
     * @param properties 统一配置，不能为 null；构造阶段会校验自动注册配置
     * @throws IllegalArgumentException 配置非法时（例如 auto-register=true 但未声明实例）
     */
    public WeaverClientLifecycle(WeaverClient client, DiscoveryProperties properties) {
        this(client, requireProperties(properties).toAutoRegistrations(), properties.isAutoStartup(),
                SmartLifecycle.DEFAULT_PHASE);
    }

    /**
     * 显式构造生命周期绑定。
     *
     * @param client 客户端，不能为 null
     * @param autoRegistrations 启动后自动注册的实例列表，可为空
     * @param autoStartup 是否随容器自动启动
     * @param phase SmartLifecycle 阶段值
     */
    public WeaverClientLifecycle(WeaverClient client, List<InstanceRegistration> autoRegistrations,
                                 boolean autoStartup, int phase) {
        if (client == null) {
            throw new IllegalArgumentException("client must not be null");
        }
        this.client = client;
        this.autoRegistrations = autoRegistrations == null
                ? Collections.<InstanceRegistration>emptyList()
                : Collections.unmodifiableList(new ArrayList<InstanceRegistration>(autoRegistrations));
        this.autoStartup = autoStartup;
        this.phase = phase;
    }

    /**
     * 容器启动回调：启动客户端，并在配置了 {@code discovery.auto-register} 时注册实例。
     *
     * <p>失败处理：若自动注册返回被拒绝的回执或发生异常，立即关闭客户端并抛出
     * {@link IllegalStateException}（或原异常），避免出现"容器已启动但注册未生效"的半可用状态。</p>
     */
    @Override
    public void start() {
        synchronized (lifecycleLock) {
            if (running) {
                return;
            }
            if (client.isClosed()) {
                throw new IllegalStateException("WeaverClient is already closed and cannot be started again");
            }
            client.start();
            try {
                registerAutoInstances();
            } catch (RuntimeException ex) {
                // 自动注册失败：关闭客户端，防止残留连接/线程，并把关闭异常作为 suppressed 保留。
                try {
                    client.close();
                } catch (RuntimeException closeEx) {
                    ex.addSuppressed(closeEx);
                }
                throw ex;
            }
            running = true;
            LOGGER.info("Weaver client lifecycle started (sessionId={}, autoRegistered={})",
                    client.sessionId(), autoRegistrations.size());
        }
    }

    /**
     * 容器关闭回调：关闭客户端并重置运行态；重复调用幂等。
     */
    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            try {
                client.close();
            } finally {
                running = false;
            }
        }
    }

    /**
     * 带回调的停止方法（SmartLifecycle 契约）：无论停止是否抛异常都回调，避免容器关闭被卡住。
     *
     * @param callback 停止完成回调
     */
    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            if (callback != null) {
                callback.run();
            }
        }
    }

    /** @return 是否处于运行态 */
    @Override
    public boolean isRunning() {
        synchronized (lifecycleLock) {
            return running;
        }
    }

    /** @return 是否随容器自动启动 */
    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** @return 生命周期阶段值 */
    @Override
    public int getPhase() {
        return phase;
    }

    /** @return 受管的 SDK 客户端（便于业务在非自动启动场景下手工操作） */
    public WeaverClient getClient() {
        return client;
    }

    /**
     * 执行显式配置的自动注册，并校验每一条回执。
     *
     * @throws IllegalStateException 存在被服务端拒绝的实例时（信息包含实例地址与错误码）
     */
    private void registerAutoInstances() {
        if (autoRegistrations.isEmpty()) {
            return;
        }
        List<InstanceAck> acks = client.register(autoRegistrations);
        StringBuilder rejected = new StringBuilder();
        for (InstanceAck ack : acks) {
            if (!ack.getAccepted()) {
                if (rejected.length() > 0) {
                    rejected.append("; ");
                }
                rejected.append(ack.getKey().getHost()).append(':').append(ack.getKey().getPort())
                        .append(" code=").append(ack.getCode()).append(" message=").append(ack.getMessage());
            }
        }
        if (rejected.length() > 0) {
            throw new IllegalStateException("Weaver auto-register failed, rejected instance(s): " + rejected);
        }
    }

    /** 构造期校验 properties 非空，便于给出准确错误信息。 */
    private static DiscoveryProperties requireProperties(DiscoveryProperties properties) {
        if (properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        return properties;
    }
}
