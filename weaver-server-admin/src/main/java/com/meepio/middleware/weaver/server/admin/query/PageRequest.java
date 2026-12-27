package com.meepio.middleware.weaver.server.admin.query;

/**
 * 管理查询的分页参数（1 基页码 + 页大小）。
 *
 * <p>设计约束（§12.4）：管理列表强制分页、禁止一次拉全量。本类在构造时把非法值收敛到合法范围：</p>
 * <ul>
 *   <li>{@code page < 1} 归一化为 1；</li>
 *   <li>{@code pageSize <= 0} 使用默认页大小；{@code pageSize > maxPageSize} 截断到上限；</li>
 *   <li>{@code offset()} 用 long 计算，避免页码极大时 int 溢出。</li>
 * </ul>
 */
public final class PageRequest {
    /** 1 基页码。 */
    private final int page;
    /** 页大小（已截断到上限内）。 */
    private final int pageSize;

    private PageRequest(int page, int pageSize) {
        this.page = page;
        this.pageSize = pageSize;
    }

    /**
     * 构造分页参数。
     *
     * @param page           请求页码（1 基），非法值归一到 1
     * @param pageSize       请求页大小，非法值使用默认值、超限截断
     * @param defaultPageSize 默认页大小（正数）
     * @param maxPageSize     页大小上限（正数）
     * @return 归一化后的分页参数
     */
    public static PageRequest of(Integer page, Integer pageSize, int defaultPageSize, int maxPageSize) {
        int normalizedPage = (page == null || page.intValue() < 1) ? 1 : page.intValue();
        int normalizedSize;
        if (pageSize == null || pageSize.intValue() <= 0) {
            normalizedSize = Math.min(defaultPageSize, maxPageSize);
        } else {
            normalizedSize = Math.min(pageSize.intValue(), maxPageSize);
        }
        return new PageRequest(normalizedPage, normalizedSize);
    }

    /** @return 1 基页码 */
    public int page() {
        return page;
    }

    /** @return 页大小 */
    public int pageSize() {
        return pageSize;
    }

    /** @return 起始偏移量（0 基；long 防止溢出） */
    public long offset() {
        return (long) (page - 1) * (long) pageSize;
    }
}

