package com.meepio.middleware.weaver.sdk.cp;

import com.meepio.middleware.weaver.proto.ServiceKey;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link PersistentInstanceRegistration} 参数校验与不可变语义单测。
 */
class PersistentInstanceRegistrationTest {
    /** 合法服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.newBuilder().setGroup("default")
            .setNamespace("default").setServiceName("orders").build();

    /** 默认值：enabled=true、weight=0、protocol/metadata 为空，metadata 按 key 排序且不可修改。 */
    @Test
    void appliesDefaultsAndSortsMetadata() {
        Map<String, String> metadata = new HashMap<String, String>();
        metadata.put("b", "2");
        metadata.put("a", null);
        PersistentInstanceRegistration registration = PersistentInstanceRegistration.builder()
                .serviceKey(SERVICE)
                .host(" 10.0.0.1 ")
                .port(8080)
                .instanceId("inst-1").cluster("default")
                .metadata(metadata)
                .build();

        assertThat(registration.serviceKey()).isEqualTo(SERVICE);
        assertThat(registration.host()).isEqualTo("10.0.0.1");
        assertThat(registration.port()).isEqualTo(8080);
        assertThat(registration.instanceId()).isEqualTo("inst-1");
        assertThat(registration.enabled()).isTrue();
        assertThat(registration.weight()).isZero();
        assertThat(registration.metadata()).containsExactly(
                org.assertj.core.api.Assertions.entry("a", ""),
                org.assertj.core.api.Assertions.entry("b", "2"));
        assertThat(registration.protocol()).isEmpty();
        assertThat(registration.zone()).isEmpty();
        assertThat(registration.region()).isEmpty();
        assertThat(registration.version()).isEmpty();
        assertThatThrownBy(() -> registration.metadata().put("c", "3"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    /** 必填字段缺失、端口越界或权重为负时在本地 fail-fast。 */
    @Test
    void validatesRequiredFieldsAndRanges() {
        assertThatThrownBy(() -> PersistentInstanceRegistration.builder()
                .host("10.0.0.1").port(8080).instanceId("inst-1").cluster("default").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("serviceKey");
        assertThatThrownBy(() -> PersistentInstanceRegistration.builder()
                .serviceKey(SERVICE).port(8080).instanceId("inst-1").cluster("default").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("host");
        assertThatThrownBy(() -> PersistentInstanceRegistration.builder()
                .serviceKey(SERVICE).host("10.0.0.1").port(0).instanceId("inst-1").cluster("default").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("port");
        assertThatThrownBy(() -> PersistentInstanceRegistration.builder()
                .serviceKey(SERVICE).host("10.0.0.1").port(8080).instanceId(" ").cluster("default").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("instanceId");
        assertThatThrownBy(() -> PersistentInstanceRegistration.builder()
                .serviceKey(SERVICE).host("10.0.0.1").port(8080).instanceId("inst-1").cluster("default")
                .weight(-1).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("weight");
    }
}
