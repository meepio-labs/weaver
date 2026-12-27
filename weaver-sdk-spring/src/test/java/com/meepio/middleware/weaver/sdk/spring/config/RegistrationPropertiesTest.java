package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.proto.InstanceRegistration;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link RegistrationProperties} 单元测试：覆盖默认命名空间/集群、字段裁剪与
 * protobuf 转换、必填项与端口范围校验、元数据中 null 键值的过滤。
 */
class RegistrationPropertiesTest {

    @Test
    void convertsWithDefaultsAndTrimsFields() {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setServiceName(" orders ");
        reg.setHost(" 10.0.0.1 ");
        reg.setPort(8080);
        reg.setProtocol(" http ");
        reg.setZone(" zone-a ");
        reg.setRegion(" region-a ");
        reg.setVersion(" 1.0.0 ");
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        metadata.put("tier", "core");
        metadata.put(null, "ignored");
        metadata.put("nullValue", null);
        reg.setMetadata(metadata);

        InstanceRegistration proto = reg.toProto();

        assertThat(proto.getServiceKey().getNamespace()).isEqualTo("default");
        assertThat(proto.getServiceKey().getCluster()).isEqualTo("default");
        assertThat(proto.getServiceKey().getServiceName()).isEqualTo("orders");
        assertThat(proto.getHost()).isEqualTo("10.0.0.1");
        assertThat(proto.getPort()).isEqualTo(8080);
        assertThat(proto.getProtocol()).isEqualTo("http");
        assertThat(proto.getZone()).isEqualTo("zone-a");
        assertThat(proto.getRegion()).isEqualTo("region-a");
        assertThat(proto.getVersion()).isEqualTo("1.0.0");
        assertThat(proto.getMetadataMap()).containsOnlyKeys("tier");
    }

    @Test
    void blankNamespaceAndClusterFallBackToDefault() {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setNamespace("  ");
        reg.setCluster("");
        reg.setServiceName("orders");
        reg.setHost("10.0.0.1");
        reg.setPort(8080);

        InstanceRegistration proto = reg.toProto();

        assertThat(proto.getServiceKey().getNamespace()).isEqualTo("default");
        assertThat(proto.getServiceKey().getCluster()).isEqualTo("default");
    }

    @Test
    void rejectsBlankServiceName() {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setServiceName("  ");
        reg.setHost("10.0.0.1");
        reg.setPort(8080);

        assertThatThrownBy(reg::toProto)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("service-name");
    }

    @Test
    void rejectsBlankHost() {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setServiceName("orders");
        reg.setHost(" ");
        reg.setPort(8080);

        assertThatThrownBy(reg::toProto)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("host");
    }

    @Test
    void rejectsOutOfRangePort() {
        RegistrationProperties zero = new RegistrationProperties();
        zero.setServiceName("orders");
        zero.setHost("10.0.0.1");
        zero.setPort(0);
        assertThatThrownBy(zero::toProto)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1..65535");

        RegistrationProperties tooLarge = new RegistrationProperties();
        tooLarge.setServiceName("orders");
        tooLarge.setHost("10.0.0.1");
        tooLarge.setPort(65536);
        assertThatThrownBy(tooLarge::toProto)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1..65535");
    }

    @Test
    void nullFieldsNormalizeToEmptyStringsAndEmptyMetadata() {
        RegistrationProperties reg = new RegistrationProperties();
        reg.setServiceName("orders");
        reg.setHost("10.0.0.1");
        reg.setPort(8080);
        reg.setProtocol(null);
        reg.setZone(null);
        reg.setRegion(null);
        reg.setVersion(null);
        reg.setMetadata(null);

        InstanceRegistration proto = reg.toProto();

        assertThat(proto.getProtocol()).isEmpty();
        assertThat(proto.getZone()).isEmpty();
        assertThat(proto.getRegion()).isEmpty();
        assertThat(proto.getVersion()).isEmpty();
        assertThat(reg.getMetadata()).isEmpty();
    }
}
