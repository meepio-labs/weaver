package com.meepio.middleware.weaver.server.admin.query;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 管理查询的统一分页结果。
 *
 * <p>约定：{@code items} 只包含当前页数据，{@code total} 是过滤后的总条数；
 * {@link #slice(List, PageRequest)} 提供稳定的内存分页工具（adapter 负责稳定排序后再切页），
 * 避免各接口对越界页、空集合的处理写出不同语义。</p>
 *
 * @param <T> 列表元素类型
 */
public final class PageResult<T> {
    /** 当前页数据（不可变）。 */
    private final List<T> items;
    /** 当前页码（1 基）。 */
    private final int page;
    /** 页大小。 */
    private final int pageSize;
    /** 过滤后的总条数。 */
    private final long total;

    private PageResult(List<T> items, int page, int pageSize, long total) {
        this.items = Collections.unmodifiableList(new ArrayList<T>(items));
        this.page = page;
        this.pageSize = pageSize;
        this.total = total;
    }

    /**
     * 构造分页结果。
     *
     * @param items    当前页数据，不能为空
     * @param page     页码
     * @param pageSize 页大小
     * @param total    总条数（非负）
     * @param <T>      元素类型
     * @return 分页结果
     */
    public static <T> PageResult<T> of(List<T> items, int page, int pageSize, long total) {
        return new PageResult<T>(items == null ? Collections.<T>emptyList() : items, page, pageSize, total);
    }

    /**
     * 对一个稳定排序的全量列表执行内存分页。
     *
     * <p>局部流程：先取总数 → 计算 [offset, offset+size) 区间 → 越界页返回空列表
     * （不视为错误，符合偏移分页习惯）→ 否则复制区间内元素。</p>
     *
     * @param all  已稳定排序的全量数据，不能为空
     * @param page 分页参数，不能为空
     * @param <T>  元素类型
     * @return 分页结果
     */
    public static <T> PageResult<T> slice(List<T> all, PageRequest page) {
        List<T> source = all == null ? Collections.<T>emptyList() : all;
        long total = source.size();
        long offset = page.offset();
        if (offset >= total) {
            return new PageResult<T>(Collections.<T>emptyList(), page.page(), page.pageSize(), total);
        }
        int fromIndex = (int) offset;
        int toIndex = (int) Math.min(total, offset + page.pageSize());
        return new PageResult<T>(new ArrayList<T>(source.subList(fromIndex, toIndex)),
                page.page(), page.pageSize(), total);
    }

    /** @return 当前页数据（不可变） */
    public List<T> items() {
        return items;
    }

    /** @return 当前页码（1 基） */
    public int page() {
        return page;
    }

    /** @return 页大小 */
    public int pageSize() {
        return pageSize;
    }

    /** @return 总条数 */
    public long total() {
        return total;
    }

    /** @return 是否还有下一页 */
    public boolean hasMore() {
        return (long) page * (long) pageSize < total;
    }
}

