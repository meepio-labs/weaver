package com.meepio.middleware.weaver.cp.service.catalog;

/**
 * 服务目录分页查询条件（与传输层无关的领域对象）。
 *
 * <p>字段语义：</p>
 * <ul>
 *   <li>{@code namespace}：为空表示不按命名空间过滤；</li>
 *   <li>{@code group}：为空表示不按逻辑分组过滤；非空时按 group 精确匹配；</li>
 *   <li>{@code prefix}：按服务名前缀过滤，为空表示不过滤；</li>
 *   <li>{@code pageSize}：每页条数，0 表示使用服务端默认值；超过上限由服务层拒绝；</li>
 *   <li>{@code pageToken}：上一页返回的 {@code nextPageToken}，首页为空串。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象；构造时将 null 归一化为空串，避免上层到处判空。</p>
 */
public final class ListServicesQuery {
    /** 命名空间过滤条件，非 null（空串表示不过滤）。 */
    private final String namespace;
    /** 逻辑分组过滤条件，非 null（空串表示不过滤）。 */
    private final String group;
    /** 服务名前缀过滤条件，非 null（空串表示不过滤）。 */
    private final String prefix;
    /** 每页条数，0 表示使用服务端默认值。 */
    private final int pageSize;
    /** 分页令牌，非 null（空串表示首页）。 */
    private final String pageToken;

    private ListServicesQuery(String namespace, String group, String prefix, int pageSize, String pageToken) {
        this.namespace = namespace == null ? "" : namespace;
        this.group = group == null ? "" : group;
        this.prefix = prefix == null ? "" : prefix;
        this.pageSize = pageSize;
        this.pageToken = pageToken == null ? "" : pageToken;
    }

    /**
     * 构造查询条件。
     *
     * @param namespace 命名空间过滤，可为 null
     * @param prefix    服务名前缀过滤，可为 null
     * @param pageSize  每页条数，0 表示默认值；负数/超上限由服务层校验拒绝
     * @param pageToken 分页令牌，可为 null
     * @return 不可变查询条件
     */
    public static ListServicesQuery of(String namespace, String prefix, int pageSize, String pageToken) {
        return new ListServicesQuery(namespace, "", prefix, pageSize, pageToken);
    }

    /**
     * 构造带逻辑分组过滤的查询条件。
     *
     * @param namespace 命名空间过滤，可为 null
     * @param group     逻辑分组过滤，可为 null/空（不过滤）
     * @param prefix    服务名前缀过滤，可为 null
     * @param pageSize  每页条数，0 表示默认值；负数/超上限由服务层校验拒绝
     * @param pageToken 分页令牌，可为 null
     * @return 不可变查询条件
     */
    public static ListServicesQuery of(String namespace, String group, String prefix, int pageSize,
                                       String pageToken) {
        return new ListServicesQuery(namespace, group, prefix, pageSize, pageToken);
    }

    /** @return 命名空间过滤条件（非 null，可能为空串） */
    public String namespace() {
        return namespace;
    }

    /** @return 逻辑分组过滤条件（非 null，可能为空串） */
    public String group() {
        return group;
    }

    /** @return 服务名前缀过滤条件（非 null，可能为空串） */
    public String prefix() {
        return prefix;
    }

    /** @return 每页条数（0 表示默认值） */
    public int pageSize() {
        return pageSize;
    }

    /** @return 分页令牌（非 null，可能为空串） */
    public String pageToken() {
        return pageToken;
    }
}
