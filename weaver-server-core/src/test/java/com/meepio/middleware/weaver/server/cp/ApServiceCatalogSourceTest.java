package com.meepio.middleware.weaver.server.cp;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceRef;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ApServiceCatalogSource} 单测：验证 AP 服务键与 apRev 正确映射为 CP 服务目录口径。
 */
class ApServiceCatalogSourceTest {
    /** 注入时钟。 */
    private final ManualClock clock = new ManualClock(1_000_000L);
    /** 被测 AP 引擎。 */
    private final ApEngine engine = new ApEngine("node-a", 1L, RegistryConfig.defaults(), clock, null);
    /** 适配后的数据源。 */
    private final ApServiceCatalogSource source = new ApServiceCatalogSource(engine);

    /** 注册实例后服务目录可见该服务，且 apRev 与 AP 引擎一致。 */
    @Test
    void mapsApServicesAndVersions() {
        ServiceKey service = InstanceFixtures.service("orders");
        SessionInfo session = engine.openSession();
        InstanceRegistration registration = InstanceFixtures.registration(service, "10.0.0.1", 8080);
        engine.register(session.sessionId(), registration);

        ServiceRef ref = ServiceRef.of("default", "default", "orders");
        assertThat(source.serviceRefs()).containsExactly(ref);
        assertThat(source.apRev(ref)).isEqualTo(engine.apRev(service)).isPositive();
    }

    /** 不存在的服务 apRev 返回 0，不抛异常。 */
    @Test
    void returnsZeroForUnknownService() {
        assertThat(source.apRev(ServiceRef.of("default", "default", "missing"))).isZero();
    }
}
