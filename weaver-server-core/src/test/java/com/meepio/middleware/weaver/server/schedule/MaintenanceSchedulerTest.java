package com.meepio.middleware.weaver.server.schedule;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link MaintenanceScheduler} 单测：使用手动时钟精确驱动宽限期与 TTL 清理，不依赖真实等待。
 */
class MaintenanceSchedulerTest {
    /** 测试集群节点 ID。 */
    private static final String NODE = "node-a";
    /** 测试 epoch。 */
    private static final long EPOCH = 1L;

    /** 手动时钟，初始时间固定，避免测试受真实时间影响。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎，使用默认配置（宽限 3s、TTL 15s）。 */
    private final ApEngine engine = new ApEngine(NODE, EPOCH, RegistryConfig.defaults(), clock, null);
    /** 被测维护调度器。 */
    private final MaintenanceScheduler scheduler = new MaintenanceScheduler(engine, RegistryConfig.defaults());
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("orders");
    /** 测试注册信息。 */
    private final InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.1", 8080);

    /** 断流后推进时间超过宽限期，手动宽限扫描应删除实例并生成墓碑。 */
    @Test
    void sweepGraceNowDeletesDisconnectedSessionAfterGrace() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);
        engine.disconnectSession(session.sessionId());

        // 宽限期未到：扫描不删除，实例仍存活。
        clock.advance(2_999L);
        assertThat(scheduler.sweepGraceNow()).isZero();
        assertThat(engine.record(registration.instanceKey()).deleted()).isFalse();

        // 宽限期到期：条件删除并留下墓碑。
        clock.advance(1L);
        assertThat(scheduler.sweepGraceNow()).isEqualTo(1);
        assertThat(engine.record(registration.instanceKey()).deleted()).isTrue();
    }

    /** 会话静默超过 TTL，TTL 兜底扫描应删除实例；未超时前不删除。 */
    @Test
    void sweepTtlNowDeletesSilentlyLostSessionAfterTtl() {
        SessionInfo session = engine.openSession();
        engine.register(session.sessionId(), registration);

        // 未超过 15s TTL：不删除。
        clock.advance(14_999L);
        assertThat(scheduler.sweepTtlNow()).isZero();
        assertThat(engine.record(registration.instanceKey()).deleted()).isFalse();

        // 超过 TTL（判定为严格大于）：再多推进 2ms 后删除。
        clock.advance(2L);
        assertThat(scheduler.sweepTtlNow()).isEqualTo(1);
        assertThat(engine.record(registration.instanceKey()).deleted()).isTrue();
    }

    /** start/stop 必须幂等，重复调用不抛异常。 */
    @Test
    void startAndStopAreIdempotent() {
        scheduler.start();
        scheduler.start();
        scheduler.stop();
        scheduler.stop();
    }
}
