package com.meepio.middleware.weaver.sdk.spring.config;

import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Spring / Spring Boot 配置中的单条自动注册实例声明（{@code discovery.instances[i].*}）。
 *
 * <p>该类是纯 Java Bean：无 Spring 注解，既能被 Spring Boot 2/3 的
 * {@code @ConfigurationProperties} 绑定，也能被普通 Spring 的
 * {@code DiscoveryPropertyBinder} 手工绑定，从而保证三种接入形态配置项一致。</p>
 *
 * <p>本类只承载业务配置，不做任何网络或注册动作；真正的注册发生在
 * {@code WeaverClientLifecycle#start()} 中（仅当 {@code discovery.auto-register=true}）。</p>
 */
public class RegistrationProperties {
    /** 服务命名空间，默认 {@code default}。 */
    private String namespace = "default";
    /** 服务逻辑分组/别名，默认 {@code default}。 */
    private String group = "default";
    /** 服务集群，默认 {@code default}。 */
    private String cluster = "default";
    /** 服务名（必填）。 */
    private String serviceName;
    /** 实例主机地址（必填）。 */
    private String host;
    /** 实例端口，范围 1..65535（必填）。 */
    private int port;
    /** 实例协议，默认 {@code http}。 */
    private String protocol = "http";
    /** 可用区，默认空串。 */
    private String zone = "";
    /** 地域，默认空串。 */
    private String region = "";
    /** 实例版本号，默认空串。 */
    private String version = "";
    /** 实例扩展元数据，默认空 Map；序列化顺序按插入顺序稳定输出。 */
    private Map<String, String> metadata = new LinkedHashMap<String, String>();

    /** @return 命名空间 */
    public String getNamespace() {
        return namespace;
    }

    /** @param namespace 命名空间；空白时按默认值 {@code default} 处理 */
    public void setNamespace(String namespace) {
        this.namespace = namespace;
    }

    /** @return 逻辑分组/别名 */
    public String getGroup() {
        return group;
    }

    /** @param group 逻辑分组/别名；空白时按默认值 {@code default} 处理 */
    public void setGroup(String group) {
        this.group = group;
    }

    /** @return 集群名 */
    public String getCluster() {
        return cluster;
    }

    /** @param cluster 集群名；空白时按默认值 {@code default} 处理 */
    public void setCluster(String cluster) {
        this.cluster = cluster;
    }

    /** @return 服务名 */
    public String getServiceName() {
        return serviceName;
    }

    /** @param serviceName 服务名 */
    public void setServiceName(String serviceName) {
        this.serviceName = serviceName;
    }

    /** @return 实例主机 */
    public String getHost() {
        return host;
    }

    /** @param host 实例主机 */
    public void setHost(String host) {
        this.host = host;
    }

    /** @return 实例端口 */
    public int getPort() {
        return port;
    }

    /** @param port 实例端口 */
    public void setPort(int port) {
        this.port = port;
    }

    /** @return 实例协议 */
    public String getProtocol() {
        return protocol;
    }

    /** @param protocol 实例协议 */
    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }

    /** @return 可用区 */
    public String getZone() {
        return zone;
    }

    /** @param zone 可用区 */
    public void setZone(String zone) {
        this.zone = zone;
    }

    /** @return 地域 */
    public String getRegion() {
        return region;
    }

    /** @param region 地域 */
    public void setRegion(String region) {
        this.region = region;
    }

    /** @return 版本号 */
    public String getVersion() {
        return version;
    }

    /** @param version 版本号 */
    public void setVersion(String version) {
        this.version = version;
    }

    /** @return 扩展元数据（可变 Map，Boot 绑定器会直接写入） */
    public Map<String, String> getMetadata() {
        return metadata;
    }

    /** @param metadata 扩展元数据；为 null 时重置为空 Map */
    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata == null ? new LinkedHashMap<String, String>() : metadata;
    }

    /**
     * 将配置转换为 SDK 注册请求体，并在本地做完整性校验（fail-fast，不静默忽略错误配置）。
     *
     * @return 可直接提交给 {@code WeaverClient.register} 的注册请求
     * @throws IllegalArgumentException 必填项缺失或端口越界时
     */
    public InstanceRegistration toProto() {
        if (isBlank(serviceName)) {
            throw new IllegalArgumentException("discovery.instances[].service-name must not be blank");
        }
        if (isBlank(host)) {
            throw new IllegalArgumentException("discovery.instances[].host must not be blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("discovery.instances[].port must be in range 1..65535, got " + port);
        }
        if (isBlank(group)) {
            throw new IllegalArgumentException("discovery.instances[].group must not be blank");
        }
        ServiceKey key = ServiceKey.newBuilder()
                .setNamespace(isBlank(namespace) ? "default" : namespace.trim())
                .setGroup(group.trim())
                .setServiceName(serviceName.trim())
                .build();
        InstanceRegistration.Builder builder = InstanceRegistration.newBuilder()
                .setServiceKey(key)
                .setHost(host.trim())
                .setPort(port)
                .setCluster(isBlank(cluster) ? "default" : cluster.trim())
                .setProtocol(protocol == null ? "" : protocol.trim())
                .setZone(zone == null ? "" : zone.trim())
                .setRegion(region == null ? "" : region.trim())
                .setVersion(version == null ? "" : version.trim());
        if (metadata != null) {
            // 过滤 null key/value，避免 protobuf Map 写入 NPE；保持配置顺序保证可复现。
            for (Map.Entry<String, String> entry : metadata.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    builder.putMetadata(entry.getKey(), entry.getValue());
                }
            }
        }
        return builder.build();
    }

    /** 空白字符串判断（含 null），不依赖 JDK 11 的 String#isBlank。 */
    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
