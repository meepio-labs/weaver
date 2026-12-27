package com.meepio.middleware.weaver.cp.model.policy;

import java.util.Objects;

/**
 * CP 配额策略：命名空间/服务维度上的实例数与服务数上限。
 *
 * <p>边界说明：AP 接入节点本地对单会话/单服务实例数做限流，那是节点本地近似配额；
 * 全局配额只能由 CP 策略层做预校验，属于近似控制，不承诺跨节点强一致实时扣减。
 * 服务名使用 {@code *} 表示命名空间级默认配额。</p>

 * <p>线程安全：不可变值对象。</p>
 */
public final class QuotaPolicy {
    /** 命名空间，非空。 */
    private final String namespace;
    /** 服务名；{@code *} 表示命名空间级默认配额。 */
    private final String serviceName;
    /** 单服务最大实例数，{@code < 0} 表示不限制。 */
    private final int maxInstances;
    /** 命名空间最大服务数，{@code < 0} 表示不限制。 */
    private final int maxServices;

    private QuotaPolicy(String namespace, String serviceName, int maxInstances, int maxServices) {
        Objects.requireNonNull(namespace, "namespace");
        if (namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace must not be empty");
        }
        this.namespace = namespace;
        this.serviceName = serviceName == null || serviceName.isEmpty() ? "*" : serviceName;
        this.maxInstances = maxInstances;
        this.maxServices = maxServices;
    }

    /**
     * 构造配额策略。
     *
     * @param namespace    命名空间，非空
     * @param serviceName  服务名，null/空串归一化为 {@code *}
     * @param maxInstances 单服务最大实例数，负数表示不限制
     * @param maxServices  命名空间最大服务数，负数表示不限制
     * @return 不可变配额策略
     */
    public static QuotaPolicy of(String namespace, String serviceName, int maxInstances, int maxServices) {
        return new QuotaPolicy(namespace, serviceName, maxInstances, maxServices);
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名（可能为 {@code *}） */
    public String serviceName() {
        return serviceName;
    }

    /** @return 单服务最大实例数，负数表示不限制 */
    public int maxInstances() {
        return maxInstances;
    }

    /** @return 命名空间最大服务数，负数表示不限制 */
    public int maxServices() {
        return maxServices;
    }

    /** @return 配额键：{@code namespace|serviceName} */
    public String key() {
        return keyOf(namespace, serviceName);
    }

    /**
     * 计算配额键，供状态机 Map 定位使用。
     *
     * @param namespace   命名空间
     * @param serviceName 服务名，null/空串归一化为 {@code *}
     * @return 配额键
     */
    public static String keyOf(String namespace, String serviceName) {
        String svc = serviceName == null || serviceName.isEmpty() ? "*" : serviceName;
        return namespace + "|" + svc;
    }

    /** 基于全部字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof QuotaPolicy)) {
            return false;
        }
        QuotaPolicy that = (QuotaPolicy) o;
        return maxInstances == that.maxInstances && maxServices == that.maxServices
                && namespace.equals(that.namespace) && serviceName.equals(that.serviceName);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(namespace, serviceName, maxInstances, maxServices);
    }
}
