package com.meepio.middleware.weaver.ap.model.instance;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link ServiceKey} 三元组（含必填 group；cluster 已下沉为实例属性）语义测试。 */
class ServiceKeyTest {

    /** group 必须显式携带且非空；默认分组也需显式传 default。 */
    @Test
    void requiresNonEmptyGroup() {
        assertThat(ServiceKey.of("ns", "default", "orders").group()).isEqualTo("default");
        assertThat(ServiceKey.of("ns", "gray", "orders").group()).isEqualTo("gray");
        assertThatThrownBy(() -> ServiceKey.of("ns", "", "orders"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("group");
        assertThatThrownBy(() -> ServiceKey.of("ns", null, "orders"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("group");
    }

    /** group 参与相等性、哈希与排序；不同 group 视为不同服务键。 */
    @Test
    void groupParticipatesInIdentityAndOrdering() {
        ServiceKey base = ServiceKey.of("ns", "default", "orders");
        ServiceKey gray = ServiceKey.of("ns", "gray", "orders");
        assertThat(base).isNotEqualTo(gray);
        assertThat(base.hashCode()).isNotEqualTo(gray.hashCode());
        // compareTo 顺序：namespace -> group -> serviceName；default 在 gray 之前。
        assertThat(base.compareTo(gray)).isLessThan(0);
        assertThat(base.toString()).isEqualTo("ns/default/orders");
        assertThat(gray.toString()).isEqualTo("ns/gray/orders");
    }
}

