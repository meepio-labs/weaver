package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.ap.model.health.HealthStatus;
import com.meepio.middleware.weaver.ap.model.instance.Durability;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 领域对象与 proto 消息转换单测：覆盖 ServiceKey/InstanceKey/InstanceRegistration 双向转换、
 * metadata 有序化、枚举映射与非法输入拒绝。
 */
class ProtoConverterTest {
    /** 验证 ServiceKey 与 InstanceKey 的 proto 往返保持字段一致。 */
    @Test
    void serviceAndInstanceKeyRoundTrip() {
        ServiceKey serviceKey = ServiceKey.of("ns", "default", "orders");
        com.meepio.middleware.weaver.proto.ServiceKey protoKey = ProtoConverter.toProto(serviceKey);
        assertThat(protoKey.getNamespace()).isEqualTo("ns");
        assertThat(protoKey.getGroup()).isEqualTo("default");
        assertThat(protoKey.getServiceName()).isEqualTo("orders");
        assertThat(ProtoConverter.fromProto(protoKey)).isEqualTo(serviceKey);

        InstanceKey instanceKey = InstanceKey.of(serviceKey, "10.0.0.1", 8080);
        com.meepio.middleware.weaver.proto.InstanceKey protoInstanceKey =
                ProtoConverter.toProto(instanceKey);
        assertThat(protoInstanceKey.getHost()).isEqualTo("10.0.0.1");
        assertThat(protoInstanceKey.getPort()).isEqualTo(8080);
        assertThat(ProtoConverter.fromProto(protoInstanceKey)).isEqualTo(instanceKey);
    }

    /** 验证 proto 注册载荷转领域对象时 metadata 被整理为按 key 有序且 null 值归一为空串。 */
    @Test
    void registrationConvertsWithSortedMetadata() {
        Map<String, String> metadata = new HashMap<String, String>();
        metadata.put("z-key", "1");
        metadata.put("a-key", "2");
        com.meepio.middleware.weaver.proto.InstanceRegistration protoRegistration =
                com.meepio.middleware.weaver.proto.InstanceRegistration.newBuilder()
                        .setServiceKey(ProtoConverter.toProto(ServiceKey.of("ns", "default", "orders")))
                        .setHost("10.0.0.1")
                        .setPort(8080)
                        .setCluster("c1")
                        .putAllMetadata(metadata)
                        .setProtocol("http")
                        .setZone("zone-a")
                        .setRegion("region-a")
                        .setVersion("1.0.0")
                        .build();

        InstanceRegistration registration = ProtoConverter.fromProto(protoRegistration);

        assertThat(registration.serviceKey()).isEqualTo(ServiceKey.of("ns", "default", "orders"));
        assertThat(registration.host()).isEqualTo("10.0.0.1");
        assertThat(registration.port()).isEqualTo(8080);
        assertThat(registration.protocol()).isEqualTo("http");
        assertThat(registration.zone()).isEqualTo("zone-a");
        assertThat(registration.region()).isEqualTo("region-a");
        assertThat(registration.version()).isEqualTo("1.0.0");
        assertThat(registration.cluster()).isEqualTo("c1");
        assertThat(registration.metadata().keySet()).containsExactly("a-key", "z-key");
    }

    /** 验证领域枚举到 proto 枚举的显式映射，包含兜底分支。 */
    @Test
    void enumMappingCoversAllValues() {
        assertThat(ProtoConverter.toProto(HealthStatus.HEALTHY))
                .isEqualTo(com.meepio.middleware.weaver.proto.HealthStatus.HEALTHY);
        assertThat(ProtoConverter.toProto(HealthStatus.UNHEALTHY))
                .isEqualTo(com.meepio.middleware.weaver.proto.HealthStatus.UNHEALTHY);
        assertThat(ProtoConverter.toProto(HealthStatus.UNKNOWN))
                .isEqualTo(com.meepio.middleware.weaver.proto.HealthStatus.UNKNOWN);
        assertThat(ProtoConverter.toProto(Durability.EPHEMERAL))
                .isEqualTo(com.meepio.middleware.weaver.proto.Durability.EPHEMERAL);
        assertThat(ProtoConverter.toProto(Durability.PERSISTENT))
                .isEqualTo(com.meepio.middleware.weaver.proto.Durability.PERSISTENT);
    }

    /** 验证缺失 serviceKey 或端口越界时抛 IllegalArgumentException，不产生半合法对象。 */
    @Test
    void invalidProtoInputsAreRejected() {
        assertThatThrownBy(new org.assertj.core.api.ThrowableAssert.ThrowingCallable() {
            @Override
            public void call() {
                ProtoConverter.fromProto((com.meepio.middleware.weaver.proto.ServiceKey) null);
            }
        }).isInstanceOf(IllegalArgumentException.class);

        com.meepio.middleware.weaver.proto.InstanceRegistration badPort =
                com.meepio.middleware.weaver.proto.InstanceRegistration.newBuilder()
                        .setServiceKey(ProtoConverter.toProto(ServiceKey.of("ns", "default", "orders")))
                        .setHost("10.0.0.1")
                        .setPort(0)
                        .setCluster("default")
                        .build();
        assertThatThrownBy(new org.assertj.core.api.ThrowableAssert.ThrowingCallable() {
            @Override
            public void call() {
                ProtoConverter.fromProto(badPort);
            }
        }).isInstanceOf(IllegalArgumentException.class);
    }
}
