package com.meepio.middleware.weaver.ap.push.view;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ClientSnapshotAssembler} 单测：验证内部快照投影到客户端视图时过滤墓碑、
 * 折叠健康 overlay、摘要确定性以及不泄漏内部字段。
 */
class ClientSnapshotAssemblerTest {
    /** 注入时钟，保证时间可复现。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 10L, RegistryConfig.defaults(), clock, null);
    /** 测试服务键。 */
    private final ServiceKey service = InstanceFixtures.service("billing");

    /** 已删除实例（墓碑）不进入客户端视图；UNHEALTHY overlay 被折叠到对应实例。 */
    @Test
    void filtersTombstonesAndFoldsHealthOverlayIntoClientView() {
        SessionInfo session = engine.openSession();
        InstanceRegistration alive = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        InstanceRegistration removed = InstanceFixtures.registration(service, "10.0.0.2", 8080);
        engine.register(session.sessionId(), alive);
        engine.register(session.sessionId(), removed);
        engine.deregister(session.sessionId(), removed.instanceKey());
        engine.probeHealth(service, alive.instanceKey(), HealthStatus.UNHEALTHY);

        InternalApSnapshot internal = engine.captureInternalSnapshot(service);
        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(internal, 42L);

        assertThat(internal.records().size()).isEqualTo(2);
        assertThat(view.instances()).hasSize(1);
        assertThat(view.instances().get(0).key()).isEqualTo(alive.instanceKey());
        assertThat(view.instances().get(0).health()).isEqualTo(HealthStatus.UNHEALTHY);
        assertThat(view.apRev()).isEqualTo(internal.apRev());
        assertThat(view.cpRev()).isEqualTo(42L);
        assertThat(view.viewDigest()).hasSize(64);
    }

    /** 相同内部快照与 cpRev 摘要完全一致；cpRev 变化会改变摘要。 */
    @Test
    void digestIsDeterministicAndSensitiveToViewVersion() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        engine.register(session.sessionId(), reg);
        InternalApSnapshot internal = engine.captureInternalSnapshot(service);

        ClientServiceSnapshot first = ClientSnapshotAssembler.assemble(internal, 1L);
        ClientServiceSnapshot second = ClientSnapshotAssembler.assemble(internal, 1L);
        ClientServiceSnapshot otherCpRev = ClientSnapshotAssembler.assemble(internal, 2L);

        assertThat(second.viewDigest()).isEqualTo(first.viewDigest());
        assertThat(otherCpRev.viewDigest()).isNotEqualTo(first.viewDigest());
    }

    /** 客户端视图只暴露投影字段（实例 ID、启用位、存活标记、协议），不含内部字段。 */
    @Test
    void clientViewExposesOnlyProjectedFields() {
        SessionInfo session = engine.openSession();
        InstanceRegistration reg = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        engine.register(session.sessionId(), reg);
        ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(
                engine.captureInternalSnapshot(service), 0L);
        ClientInstanceView instance = view.instances().get(0);

        assertThat(instance.instanceId()).isEqualTo(engine.record(reg.instanceKey()).instanceId());
        assertThat(instance.enabled()).isTrue();
        assertThat(instance.ephemeralAlive()).isTrue();
        assertThat(instance.protocol()).isEqualTo("http");
    }
}
