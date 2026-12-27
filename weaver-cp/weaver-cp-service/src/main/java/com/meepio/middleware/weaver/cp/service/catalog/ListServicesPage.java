package com.meepio.middleware.weaver.cp.service.catalog;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 服务目录的一页查询结果。
 *
 * <p>{@code nextPageToken} 为空串表示没有后续页；非空时必须原样携带到下一次
 * {@link ListServicesQuery#pageToken()} 中继续翻页（游标为上一页最后一条服务引用）。</p>
 *
 * <p>线程安全：不可变值对象；entries 构造时做防御性拷贝并包装为不可变列表。</p>
 */
public final class ListServicesPage {
    /** 当前页条目（有序、不可变）。 */
    private final List<ServiceListEntry> entries;
    /** 下一页令牌，非 null（空串表示无后续页）。 */
    private final String nextPageToken;

    private ListServicesPage(List<ServiceListEntry> entries, String nextPageToken) {
        Objects.requireNonNull(entries, "entries");
        this.entries = Collections.unmodifiableList(new ArrayList<ServiceListEntry>(entries));
        this.nextPageToken = nextPageToken == null ? "" : nextPageToken;
    }

    /**
     * 构造一页结果。
     *
     * @param entries       当前页条目，不能为空（可为空列表）
     * @param nextPageToken 下一页令牌，可为 null（归一化为空串）
     * @return 不可变分页结果
     */
    public static ListServicesPage of(List<ServiceListEntry> entries, String nextPageToken) {
        return new ListServicesPage(entries, nextPageToken);
    }

    /** @return 当前页条目（有序不可变列表） */
    public List<ServiceListEntry> entries() {
        return entries;
    }

    /** @return 下一页令牌（非 null，可能为空串） */
    public String nextPageToken() {
        return nextPageToken;
    }

    /** @return 是否还有后续页 */
    public boolean hasMore() {
        return !nextPageToken.isEmpty();
    }
}
