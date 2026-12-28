package com.meepio.middleware.weaver.sdk.support;

import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;

/**
 * SDK 侧协议键规范化工具：把 proto {@link ServiceKey} / {@link InstanceKey} 转为内部稳定 Map 键。
 *
 * <p>使用 NUL 字符（{@code '\u0000'}）作为分隔符，避免业务字段中出现常见分隔符（如 {@code /}、{@code |}）
 * 造成键冲突；所有 SDK 内部订阅表、实例跟踪表与视图缓存必须走本类，禁止自行拼接字符串。</p>
 *
 * <p>服务键三元组 {@code (namespace, group, serviceName)} 三个字段全部必填：
 * {@code group} 必须显式携带（默认分组也需传 {@code "default"}），空值或 null 一律拒绝，不做隐式默认回退。</p>
 */
public final class SdkKeys {
    /** 常用默认逻辑分组名；仅为调用方提供显式常量，不做缺省填充。 */
    public static final String DEFAULT_GROUP = "default";
    /** 内部键字段分隔符。 */
    private static final char SEPARATOR = '\u0000';

    private SdkKeys() {
    }

    /**
     * 校验服务键并返回规范化内部键（含 namespace/group/serviceName 三字段）。
     *
     * @param serviceKey proto 服务键，不能为空
     * @return 服务内部键
     * @throws IllegalArgumentException namespace/group/serviceName 任一为空时
     */
    public static String serviceKeyId(ServiceKey serviceKey) {
        validateServiceKey(serviceKey);
        return serviceKey.getNamespace() + SEPARATOR + serviceKey.getGroup() + SEPARATOR
                + serviceKey.getServiceName();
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
     * 校验服务键三个业务字段全部非空；group 必须显式携带，不做隐式默认分组回退。
     * SDK 提前在本地失败，避免无效订阅/拉取发出无效 RPC。
     *
     * @param serviceKey 服务键，不能为空
     */
    public static void validateServiceKey(ServiceKey serviceKey) {
        if (serviceKey == null) {
            throw new IllegalArgumentException("serviceKey must not be null");
        }
        requireNonEmpty(serviceKey.getNamespace(), "namespace");
        requireNonEmpty(serviceKey.getGroup(), "group");
        requireNonEmpty(serviceKey.getServiceName(), "serviceName");
    }

    /**
     * 比较两个 proto 服务键的业务三元组是否一致。
     *
     * <p>proto 默认的 {@code equals} 会比较未知字段，这里只比较
     * {@code namespace/group/serviceName}，避免对端附加未知扩展字段时误判为不同服务。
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
                && left.getGroup().equals(right.getGroup())
                && left.getServiceName().equals(right.getServiceName());
    }

    /** 字段非空校验：null 或空串均非法，不改变原值（不做 trim）。 */
    private static void requireNonEmpty(String value, String name) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
    }
}
