package com.meepio.middleware.weaver.server.admin.service;

import java.util.Objects;

/**
 * 管理面使用的服务标识值对象（与领域 {@code ServiceKey} 解耦，避免适配层暴露领域内部类型）。
 *
 * <p>三元组标识 {@code (namespace, group, serviceName)}：三个字段全部必填并做首尾空白裁剪，
 * group 不做隐式默认分组回退（默认分组也需显式传 {@code "default"}）。cluster 已下沉为实例属性，
 * 不是服务标识的一部分。</p>
 *
 * <p>admin HTTP 路由：{@code /services/{namespace}/{serviceName}}，group 通过查询参数
 * {@code ?group=gray} 传入；{@link #path()} 返回 {@code namespace/group/serviceName}
 * 作为审计/日志目标。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.2.0
 */
public final class ServiceId {
    /** 常用默认逻辑分组名；仅为调用方提供显式常量，不做缺省填充。 */
    public static final String DEFAULT_GROUP = "default";

    /** 命名空间。 */
    private final String namespace;
    /** 逻辑分组/别名（非空，默认 default）。 */
    private final String group;
    /** 服务名。 */
    private final String serviceName;

    private ServiceId(String namespace, String group, String serviceName) {
        this.namespace = requireText(namespace, "namespace");
        this.serviceName = requireText(serviceName, "serviceName");
        this.group = requireText(group, "group");
    }

    /**
     * 构造三元组服务标识。
     *
     * @param namespace   命名空间，不能为空白
     * @param group       逻辑分组/别名，必填非空白（默认分组也需显式传 {@code default}）
     * @param serviceName 服务名，不能为空白
     * @return 不可变服务标识
     */
    public static ServiceId of(String namespace, String group, String serviceName) {
        return new ServiceId(namespace, group, serviceName);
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

    /** @return 逻辑分组/别名（非空） */
    public String group() {
        return group;
    }

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /**
     * 返回稳定的路径/审计标识：{@code namespace/group/serviceName}。
     *
     * @return 可读标识
     */
    public String path() {
        return namespace + "/" + group + "/" + serviceName;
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
        return namespace.equals(that.namespace) && group.equals(that.group)
                && serviceName.equals(that.serviceName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, group, serviceName);
    }

    @Override
    public String toString() {
        return path();
    }
}
