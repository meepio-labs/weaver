package com.meepio.middleware.weaver.server.admin.service;

import java.util.Objects;

/**
 * 管理面使用的服务标识值对象（与领域 {@code ServiceKey} 解耦，避免适配层暴露领域内部类型）。
 *
 * <p>三段式标识 {@code (namespace, serviceName, cluster)} 全部必填并做首尾空白裁剪；
 * 偏移量 0 即可作为审计记录 target 或日志字段。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ServiceId {
    /** 命名空间。 */
    private final String namespace;
    /** 服务名。 */
    private final String serviceName;
    /** 集群名。 */
    private final String cluster;

    private ServiceId(String namespace, String serviceName, String cluster) {
        this.namespace = requireText(namespace, "namespace");
        this.serviceName = requireText(serviceName, "serviceName");
        this.cluster = requireText(cluster, "cluster");
    }

    /**
     * 构造服务标识。
     *
     * @param namespace   命名空间，不能为空白
     * @param serviceName 服务名，不能为空白
     * @param cluster     集群名，不能为空白
     * @return 不可变服务标识
     */
    public static ServiceId of(String namespace, String serviceName, String cluster) {
        return new ServiceId(namespace, serviceName, cluster);
    }

    /** 校验并规范化必填文本：null 或空白视为非法参数。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value.trim();
    }

    /** @return 命名空间 */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** @return 集群名 */
    public String cluster() {
        return cluster;
    }

    /**
     * 返回稳定的路径/审计标识，格式 {@code namespace/serviceName/cluster}。
     *
     * @return 可读标识
     */
    public String path() {
        return namespace + "/" + serviceName + "/" + cluster;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ServiceId)) {
            return false;
        }
        ServiceId that = (ServiceId) o;
        return namespace.equals(that.namespace) && serviceName.equals(that.serviceName)
                && cluster.equals(that.cluster);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, serviceName, cluster);
    }

    @Override
    public String toString() {
        return path();
    }
}
