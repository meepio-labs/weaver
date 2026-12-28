package com.meepio.middleware.weaver.server.admin.query;

import java.util.Objects;

/**
 * 服务目录查询条件。
 *
 * <p>过滤语义：{@code namespace}/{@code group} 为空表示不按该维度过滤；{@code group} 为逻辑分组
 * 精确匹配；{@code prefix} 为 {@code serviceName} 的字典序前缀匹配（区分大小写）。</p>
 */
public final class ServiceQuery {
    /** 命名空间过滤（空串表示不过滤）。 */
    private final String namespace;
    /** 逻辑分组过滤（空串表示不过滤）。 */
    private final String group;
    /** 服务名前缀过滤（空串表示不过滤）。 */
    private final String prefix;
    /** 分页参数。 */
    private final PageRequest page;

    /**
     * 构造查询条件（不按 group 过滤，兼容历史调用）。
     *
     * @param namespace 命名空间过滤，可为 null/空
     * @param prefix    服务名前缀过滤，可为 null/空
     * @param page      分页参数，不能为空
     */
    public ServiceQuery(String namespace, String prefix, PageRequest page) {
        this(namespace, "", prefix, page);
    }

    /**
     * 构造带逻辑分组过滤的查询条件。
     *
     * @param namespace 命名空间过滤，可为 null/空
     * @param group     逻辑分组过滤，可为 null/空（不过滤）
     * @param prefix    服务名前缀过滤，可为 null/空
     * @param page      分页参数，不能为空
     */
    public ServiceQuery(String namespace, String group, String prefix, PageRequest page) {
        this.namespace = namespace == null ? "" : namespace.trim();
        this.group = group == null ? "" : group.trim();
        this.prefix = prefix == null ? "" : prefix.trim();
        this.page = Objects.requireNonNull(page, "page");
    }

    /** @return 命名空间过滤（可能为空串） */
    public String namespace() {
        return namespace;
    }

    /** @return 逻辑分组过滤（可能为空串表示不过滤） */
    public String group() {
        return group;
    }

    /** @return 服务名前缀过滤（可能为空串） */
    public String prefix() {
        return prefix;
    }

    /** @return 分页参数 */
    public PageRequest page() {
        return page;
    }
}
