package com.meepio.middleware.weaver.sdk.support;

import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;

/**
 * SDK 侧协议键规范化工具：把 proto {@link ServiceKey} / {@link InstanceKey} 转为内部稳定 Map 键。
 *
 * <p>使用 NUL 字符（{@code '\u0000'}）作为分隔符，避免业务字段中出现常见分隔符（如 {@code /}、{@code |}）
 * 造成键冲突；所有 SDK 内部订阅表、实例跟踪表与视图缓存必须走本类，禁止自行拼接字符串。</p>
 */
public final class SdkKeys {
    /** 内部键字段分隔符。 */
    private static final char SEPARATOR = '\u0000';

    private SdkKeys() {
    }

    /**
     * 校验服务键并返回规范化内部键。
     *
     * @param serviceKey proto 服务键，不能为空
     * @return 服务内部键
     * @throws IllegalArgumentException namespace/serviceName/cluster 为空时
     */
    public static String serviceKeyId(ServiceKey serviceKey) {
        validateServiceKey(serviceKey);
        return serviceKey.getNamespace() + SEPARATOR + serviceKey.getServiceName() + SEPARATOR
                + serviceKey.getCluster();
    }

    /**
     * 校验实例键并返回规范化内部键。
     *
     * @param instanceKey proto 实例键，不能为空
     * @return 实例内部键
     */
    public static String instanceKeyId(InstanceKey instanceKey) {
        if (instanceKey == null) {
            throw new IllegalArgumentException("instanceKey must not be null");
        }
        return instanceKeyId(instanceKey.getServiceKey(), instanceKey.getHost(), instanceKey.getPort());
    }

    /**
     * 从注册请求计算实例内部键：<code>serviceKeyId + NUL + host + NUL + port</code>。
     *
     * @param registration 实例注册请求，不能为空
     * @return 实例内部键
     */
    public static String instanceKeyId(InstanceRegistration registration) {
        if (registration == null) {
            throw new IllegalArgumentException("registration must not be null");
        }
        return instanceKeyId(registration.getServiceKey(), registration.getHost(), registration.getPort());
    }

    /**
     * 组合实例内部键。
     *
     * @param serviceKey 服务键
     * @param host       主机
     * @param port       端口
     * @return 实例内部键
     */
    public static String instanceKeyId(ServiceKey serviceKey, String host, int port) {
        return serviceKeyId(serviceKey) + SEPARATOR + host + SEPARATOR + port;
    }

    /**
     * 把注册请求转换为心跳使用的 proto {@link InstanceKey}。
     *
     * @param registration 注册请求，不能为空
     * @return proto 实例键
     */
    public static InstanceKey toInstanceKey(InstanceRegistration registration) {
        if (registration == null) {
            throw new IllegalArgumentException("registration must not be null");
        }
        return InstanceKey.newBuilder()
                .setServiceKey(registration.getServiceKey())
                .setHost(registration.getHost())
                .setPort(registration.getPort())
                .build();
    }

    /**
     * 校验服务键三级字段均非空；服务端协议要求全部必填，SDK 提前在本地失败避免无效订阅/拉取。
     *
     * @param serviceKey 服务键，不能为空
     */
    public static void validateServiceKey(ServiceKey serviceKey) {
        if (serviceKey == null) {
            throw new IllegalArgumentException("serviceKey must not be null");
        }
        requireNonEmpty(serviceKey.getNamespace(), "namespace");
        requireNonEmpty(serviceKey.getServiceName(), "serviceName");
        requireNonEmpty(serviceKey.getCluster(), "cluster");
    }

    /**
     * 比较两个 proto 服务键的业务三元组是否一致。
     *
     * <p>proto 默认的 {@code equals} 会比较未知字段，这里只比较
     * {@code namespace/serviceName/cluster}，避免对端附加未知扩展字段时误判为不同服务。
     * 任一参数为 null 时返回 false。</p>
     *
     * @param left  服务键 A
     * @param right 服务键 B
     * @return 三个业务字段完全一致时返回 true
     */
    public static boolean sameServiceKey(ServiceKey left, ServiceKey right) {
        if (left == null || right == null) {
            return false;
        }
        return left.getNamespace().equals(right.getNamespace())
                && left.getServiceName().equals(right.getServiceName())
                && left.getCluster().equals(right.getCluster());
    }

    /** 字段非空校验：null 或空串均非法，不改变原值（不做 trim）。 */
    private static void requireNonEmpty(String value, String name) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
    }
}
