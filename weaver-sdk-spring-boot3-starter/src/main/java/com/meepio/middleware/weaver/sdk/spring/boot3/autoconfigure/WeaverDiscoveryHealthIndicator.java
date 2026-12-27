package com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientLifecycle;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * Weaver SDK 的可选 Actuator 健康指示器（Boot 3，独立包名避免与 Boot 2 制品冲突）。
 *
 * <p>健康语义严格跟随 SDK 状态：{@code client.isReady()} 为 true（OpenSession 已建立且未关闭）时
 * 报告 {@code UP}，否则 {@code DOWN}；额外附带 sessionId 与生命周期运行态，便于排查连接问题。</p>
 *
 * <p>该类只在 classpath 存在 Actuator 时由自动装配加载；不主动发起网络探测，也不修改客户端状态。</p>
 */
public class WeaverDiscoveryHealthIndicator implements HealthIndicator {
    /** 受监测的 SDK 客户端。 */
    private final WeaverClient client;
    /** 生命周期绑定，用于展示是否处于运行态。 */
    private final WeaverClientLifecycle lifecycle;

    /**
     * @param client SDK 客户端，不能为 null
     * @param lifecycle 生命周期绑定，不能为 null
     */
    public WeaverDiscoveryHealthIndicator(WeaverClient client, WeaverClientLifecycle lifecycle) {
        this.client = client;
        this.lifecycle = lifecycle;
    }

    /**
     * 计算健康状态。
     *
     * @return 客户端就绪为 UP，否则 DOWN；附带 ready/sessionId/lifecycleRunning 详情
     */
    @Override
    public Health health() {
        boolean ready = client.isReady();
        Health.Builder builder = ready ? Health.up() : Health.down();
        builder.withDetail("ready", ready);
        String sessionId = client.sessionId();
        builder.withDetail("sessionId", sessionId == null ? "" : sessionId);
        builder.withDetail("lifecycleRunning", lifecycle.isRunning());
        return builder.build();
    }
}
