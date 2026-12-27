package com.meepio.middleware.weaver.sdk.support;

import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.ServiceKey;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SdkKeys} 单元测试：服务/实例内部键规范化与业务三元组比较。
 */
class SdkKeysTest {
    /** 内部键使用 NUL 分隔，不同三元组/地址端口组合不应碰撞。 */
    @Test
    void buildsDistinctNormalizedKeys() {
        ServiceKey first = ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("svc").setCluster("c1").build();
        ServiceKey second = ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("svc").setCluster("c2").build();

        assertThat(SdkKeys.serviceKeyId(first)).isNotEqualTo(SdkKeys.serviceKeyId(second));
        assertThat(SdkKeys.instanceKeyId(first, "10.0.0.1", 8080))
                .isNotEqualTo(SdkKeys.instanceKeyId(first, "10.0.0.1", 8081));
        assertThat(SdkKeys.instanceKeyId(first, "10.0.0.1", 8080))
                .isEqualTo(SdkKeys.instanceKeyId(InstanceKey.newBuilder()
                        .setServiceKey(first).setHost("10.0.0.1").setPort(8080).build()));
    }

    /** sameServiceKey 只比较业务三元组，忽略未知扩展字段。 */
    @Test
    void comparesOnlyBusinessTriple() {
        ServiceKey left = ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("svc").setCluster("c1").build();
        ServiceKey same = left.toBuilder().build();
        ServiceKey different = left.toBuilder().setCluster("c2").build();

        assertThat(SdkKeys.sameServiceKey(left, same)).isTrue();
        assertThat(SdkKeys.sameServiceKey(left, different)).isFalse();
        assertThat(SdkKeys.sameServiceKey(left, null)).isFalse();
        assertThat(SdkKeys.sameServiceKey(null, left)).isFalse();
    }

    /** validateServiceKey 拒绝 null 与任意空字段。 */
    @Test
    void validatesRequiredServiceKeyFields() {
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("").setServiceName("svc").setCluster("c").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("namespace");
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("").setCluster("c").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("serviceName");
        assertThatThrownBy(() -> SdkKeys.validateServiceKey(ServiceKey.newBuilder()
                .setNamespace("ns").setServiceName("svc").setCluster("").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster");
    }
}
