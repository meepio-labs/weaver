package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.Map;
import java.util.TreeMap;

/**
 * 领域模型与 proto 消息之间的权威转换器（仅处理领域对象，不含客户端视图编码）。
 * <p>
 * 设计约束：
 * <ul>
 *   <li>proto 缺省/非法字段在入口处统一校验并抛 {@link IllegalArgumentException}，
 *       由 gRPC 服务层转换为协议错误码，避免半合法对象进入 AP 状态机；</li>
 *   <li>metadata 转为有序 {@link TreeMap}，与稳定序列化/摘要口径保持一致；</li>
 *   <li>枚举转换必须显式列举，版本升级新增枚举值时由编译期或单元测试兜底暴露。</li>
 * </ul>
 */
public final class ProtoConverter {
    /** 工具类，禁止实例化。 */
    private ProtoConverter() {
    }

    /** 领域 ServiceKey → proto ServiceKey。 */
    public static com.meepio.middleware.weaver.proto.ServiceKey toProto(ServiceKey key) {
        return com.meepio.middleware.weaver.proto.ServiceKey.newBuilder()
                .setNamespace(key.namespace())
                .setGroup(key.group())
                .setServiceName(key.serviceName())
                .build();
    }

    /**
     * proto ServiceKey → 领域 ServiceKey；namespace/group/serviceName 三项必填非空。
     */
    public static ServiceKey fromProto(com.meepio.middleware.weaver.proto.ServiceKey key) {
        if (key == null) {
            throw new IllegalArgumentException("service_key is required");
        }
        return ServiceKey.of(key.getNamespace(), key.getGroup(), key.getServiceName());
    }

    /** 领域 InstanceKey → proto InstanceKey。 */
    public static com.meepio.middleware.weaver.proto.InstanceKey toProto(InstanceKey key) {
        return com.meepio.middleware.weaver.proto.InstanceKey.newBuilder()
                .setServiceKey(toProto(key.serviceKey()))
                .setHost(key.host())
                .setPort(key.port())
                .build();
    }

    /** proto InstanceKey → 领域 InstanceKey；serviceKey/host/port 非法时抛 IllegalArgumentException。 */
    public static InstanceKey fromProto(com.meepio.middleware.weaver.proto.InstanceKey key) {
        if (key == null) {
            throw new IllegalArgumentException("instance_key is required");
        }
        return InstanceKey.of(fromProto(key.getServiceKey()), key.getHost(), key.getPort());
    }

    /**
     * proto InstanceRegistration → 领域 InstanceRegistration。
     * <p>
     * 注意：协议约定注册帧不携带 sessionId，会话由 OpenSession 流隐式绑定；
     * AP 注册内容也不携带 weight/enabled，权重与启用策略在 M2 由 CP 策略投影。
     */
    public static InstanceRegistration fromProto(
            com.meepio.middleware.weaver.proto.InstanceRegistration registration) {
        if (registration == null) {
            throw new IllegalArgumentException("instance registration is required");
        }
        ServiceKey serviceKey = fromProto(registration.getServiceKey());
        Map<String, String> metadata = new TreeMap<String, String>(registration.getMetadataMap());
        return InstanceRegistration.of(serviceKey, registration.getHost(), registration.getPort(), metadata,
                registration.getProtocol(), registration.getZone(), registration.getRegion(), registration.getVersion(),
                registration.getCluster());
    }

    /** 领域健康状态 → proto 枚举。 */
    public static com.meepio.middleware.weaver.proto.HealthStatus toProto(
            com.meepio.middleware.weaver.ap.model.health.HealthStatus status) {
        switch (status) {
            case HEALTHY:
                return com.meepio.middleware.weaver.proto.HealthStatus.HEALTHY;
            case UNHEALTHY:
                return com.meepio.middleware.weaver.proto.HealthStatus.UNHEALTHY;
            case UNKNOWN:
            default:
                return com.meepio.middleware.weaver.proto.HealthStatus.UNKNOWN;
        }
    }

    /** 领域持久性 → proto 枚举。 */
    public static com.meepio.middleware.weaver.proto.Durability toProto(
            com.meepio.middleware.weaver.ap.model.instance.Durability durability) {
        switch (durability) {
            case EPHEMERAL:
                return com.meepio.middleware.weaver.proto.Durability.EPHEMERAL;
            case PERSISTENT:
                return com.meepio.middleware.weaver.proto.Durability.PERSISTENT;
            default:
                return com.meepio.middleware.weaver.proto.Durability.DURABILITY_UNSPECIFIED;
        }
    }
}
