package com.meepio.middleware.weaver.sdk.support;

import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.ServiceKey;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SdkKeys} 单元测试：服务/实例内部键规范化与三元组比较。
 */
class SdkKeysTest {
    /** 内部键使用 NUL 分隔，不同三元组/地址端口组合不应碰撞。 */
    @Test
    void buildsDistinctNormalizedKeys() {
        ServiceKey first = ServiceKey.newBuilder()
                .setNamespace("ns").setGroup("default").setServiceName("svc").build();
        ServiceKey gray = first.toBuilder().setGroup("gray").build();

        assertThat(SdkKeys.serviceKeyId(first)).isNotEqualTo(SdkKeys.serviceKeyId(gray));
        assertThat(SdkKeys.instanceKeyId(first, "10.0.0.1", 8080))
                .isNotEqualTo(SdkKeys.instanceKeyId(first, "10.0.0.1", 8081));
        assertThat(SdkKeys.instanceKeyId(first, "10.0.0.1", 8080))
                .isEqualTo(SdkKeys.instanceKeyId(InstanceKey.newBuilder()
                        .setServiceKey(first).setHost("10.0.0.1").setPort(8080).build()));
    }

    /** sameServiceKey 只比较业务三元组，忽略未知扩展字段；group 不同视为不同服务。 */
    @Test
    void comparesOnlyBusinessFields() {
        ServiceKey left = ServiceKey.newBuilder()
                .setNamespace("ns").setGroup("default").setServiceName("svc").build();
        ServiceKey same = left.toBuilder().build();
        ServiceKey gray = left.toBuilder().setGroup("gray").build();

        assertThat(SdkKeys.sameServiceKey(left, same)).isTrue();
        assertThat(SdkKeys.sameServiceKey(left, gray)).isFalse();
        assertThat(SdkKeys.sameServiceKey(left, null)).isFalse();
        assertThat(SdkKeys.sameServiceKey(null, left)).isFalse();
    }

    /** validateServiceKey 拒绝 null 与任意空字段（包括必填 group）。 */
    @Test
    void validatesRequiredServiceKeyFields() {
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("").setGroup("default").setServiceName("svc").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("namespace");
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("svc").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("group");
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("ns").setGroup("default").setServiceName("").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("serviceName");
    }
}
