package com.meepio.middleware.weaver.server.admin.query;

/**
 * 服务目录查询条件。
 *
 * <p>过滤语义：{@code namespace} 为空表示不按命名空间过滤；{@code prefix} 为空表示不按服务名前缀过滤；
 * {@code prefix} 为 {@code serviceName} 的字典序前缀匹配（区分大小写）。</p>
 */
public final class ServiceQuery {
    /** 命名空间过滤（空串表示不过滤）。 */
    private final String namespace;
    /** 服务名前缀过滤（空串表示不过滤）。 */
    private final String prefix;
    /** 分页参数。 */
    private final PageRequest page;

    /**
     * 构造查询条件。
     *
     * @param namespace 命名空间过滤，可为 null/空
     * @param prefix    服务名前缀过滤，可为 null/空
     * @param page      分页参数，不能为空
     */
    public ServiceQuery(String namespace, String prefix, PageRequest page) {
        this.namespace = namespace == null ? "" : namespace.trim();
        this.prefix = prefix == null ? "" : prefix.trim();
        this.page = java.util.Objects.requireNonNull(page, "page");
    }

    /** @return 命名空间过滤（可能为空串） */
    public String namespace() {
        return namespace;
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

