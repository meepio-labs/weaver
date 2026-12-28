package com.meepio.middleware.weaver.testing.fixture;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * AP/SDK 集成测试共享夹具：快速构造 ServiceKey、InstanceRegistration 及变更后的注册信息。
 *
 * <p>默认命名空间/分组/集群均为 "default"，默认协议 http、zone-a、region-a、版本 1.0.0。
 * 仅用于测试代码，生产模块禁止依赖本类。</p>
 */
public final class InstanceFixtures {
    private InstanceFixtures() {
    }

    /**
     * 构造默认命名空间下的服务标识。
     *
     * @param name 服务名
     * @return ServiceKey(namespace=default, group=default, service=name)
     */
    public static ServiceKey service(String name) {
        return ServiceKey.of("default", "default", name);
    }

    /**
     * 构造默认版本的实例注册信息。
     *
     * @param serviceKey 服务标识
     * @param host       实例地址
     * @param port       实例端口
     * @return 版本 1.0.0、无元数据的注册信息
     */
    public static InstanceRegistration registration(ServiceKey serviceKey, String host, int port) {
        return registration(serviceKey, host, port, "1.0.0", Collections.<String, String>emptyMap());
    }

    /**
     * 构造指定版本与元数据的实例注册信息（协议 http、zone-a、region-a）。
     *
     * @param serviceKey 服务标识
     * @param host       实例地址
     * @param port       实例端口
     * @param version    实例版本
     * @param metadata   实例元数据
     * @return 注册信息
     */
    public static InstanceRegistration registration(ServiceKey serviceKey, String host, int port,
                                                    String version, Map<String, String> metadata) {
        return InstanceRegistration.of(serviceKey, host, port, metadata, "http", "zone-a", "region-a", version,
                InstanceRegistration.DEFAULT_CLUSTER);
    }

    /**
     * 在已有注册信息基础上追加/覆盖一个元数据项，其余字段保持不变；用于触发 METADATA_UPDATE。
     *
     * @param base  基础注册信息
     * @param key   元数据 key
     * @param value 元数据 value
     * @return 新的不可变注册信息
     */
    public static InstanceRegistration withMetadata(InstanceRegistration base, String key, String value) {
        // TreeMap 保证元数据按 key 排序，与生产实现的稳定序列化口径一致。
        Map<String, String> metadata = new TreeMap<String, String>(base.metadata());
        metadata.put(key, value);
        return InstanceRegistration.of(base.serviceKey(), base.host(), base.port(), metadata,
                base.protocol(), base.zone(), base.region(), base.version(), base.cluster());
    }

    /**
     * 提取注册信息对应的实例键。
     *
     * @param registration 注册信息
     * @return 实例键
     */
    public static InstanceKey key(InstanceRegistration registration) {
        return registration.instanceKey();
    }
}
