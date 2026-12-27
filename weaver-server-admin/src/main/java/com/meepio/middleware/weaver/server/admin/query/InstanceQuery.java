package com.meepio.middleware.weaver.server.admin.query;

import java.util.Objects;

/**
 * 实例列表查询条件：定位服务键 + 是否包含墓碑 + 分页。
 *
 * <p>视图语义：默认只返回存活实例（{@code includeTombstones=false}）；内部调试视图可显式开启
 * {@code includeTombstones=true} 查看墓碑记录（设计 §12.4 内部视图需明确标注“调试视图”）。</p>
 */
public final class InstanceQuery {
    /** 命名空间。 */
    private final String namespace;
    /** 服务名。 */
    private final String serviceName;
    /** 集群名。 */
    private final String cluster;
    /** 是否包含墓碑记录。 */
    private final boolean includeTombstones;
    /** 分页参数。 */
    private final PageRequest page;

    /**
     * 构造实例查询。
     *
     * @param namespace         命名空间，不能为空白
     * @param serviceName       服务名，不能为空白
     * @param cluster           集群名，不能为空白
     * @param includeTombstones 是否包含墓碑
     * @param page              分页参数，不能为空
     */
    public InstanceQuery(String namespace, String serviceName, String cluster,
                         boolean includeTombstones, PageRequest page) {
        this.namespace = requireText(namespace, "namespace");
        this.serviceName = requireText(serviceName, "serviceName");
        this.cluster = requireText(cluster, "cluster");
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

    /** @return 服务名 */
    public String serviceName() {
        return serviceName;
    }

    /** @return 集群名 */
    public String cluster() {
        return cluster;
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

