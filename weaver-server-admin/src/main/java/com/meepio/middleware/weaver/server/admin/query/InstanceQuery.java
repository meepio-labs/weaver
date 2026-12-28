package com.meepio.middleware.weaver.server.admin.query;

import java.util.Objects;

/**
 * 实例列表查询条件：定位服务键（namespace/group/serviceName）+ 可选 cluster 过滤 + 是否包含墓碑 + 分页。
 *
 * <p>cluster 是实例级属性，不再是服务标识的一部分；{@code clusterFilter} 为空串表示不按集群过滤。
 * 视图语义：默认只返回存活实例（{@code includeTombstones=false}）；内部调试视图可显式开启
 * {@code includeTombstones=true} 查看墓碑记录。</p>
 */
public final class InstanceQuery {
    /** 命名空间。 */
    private final String namespace;
    /** 逻辑分组/别名。 */
    private final String group;
    /** 服务名。 */
    private final String serviceName;
    /** 可选集群过滤条件；空串表示不按集群过滤。 */
    private final String clusterFilter;
    /** 是否包含墓碑记录。 */
    private final boolean includeTombstones;
    /** 分页参数。 */
    private final PageRequest page;

    /**
     * 构造实例查询条件。
     *
     * @param namespace         命名空间，不能为空白
     * @param group             逻辑分组/别名，必填非空白
     * @param serviceName       服务名，不能为空白
     * @param clusterFilter     可选集群过滤条件，可为 null/空串（不按集群过滤）
     * @param includeTombstones 是否包含墓碑
     * @param page              分页参数，不能为空
     */
    public InstanceQuery(String namespace, String group, String serviceName, String clusterFilter,
                         boolean includeTombstones, PageRequest page) {
        this.namespace = requireText(namespace, "namespace");
        this.group = requireText(group, "group");
        this.serviceName = requireText(serviceName, "serviceName");
        this.clusterFilter = clusterFilter == null ? "" : clusterFilter.trim();
        this.includeTombstones = includeTombstones;
        this.page = Objects.requireNonNull(page, "page");
    }

    /** 校验并规范化必填文本。 */
    private static String requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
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

    /** @return 可选集群过滤条件（空串表示不按集群过滤） */
    public String clusterFilter() {
        return clusterFilter;
    }

    /** @return 是否包含墓碑 */
    public boolean includeTombstones() {
        return includeTombstones;
    }

    /** @return 分页参数 */
    public PageRequest page() {
        return page;
    }
}

