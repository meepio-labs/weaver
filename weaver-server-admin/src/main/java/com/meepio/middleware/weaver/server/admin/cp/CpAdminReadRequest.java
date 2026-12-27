package com.meepio.middleware.weaver.server.admin.cp;

/**
 * CP 管理读请求：查询表达式 + 可选一致性等级。
 *
 * <p>查询表达式语法由 CP 读服务定义（{@code CpQueryParser}），管理 HTTP 层不做语法解析，
 * 只原样透传；一致性等级为空时由 CP 层按默认 {@code READ_INDEX} 处理。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class CpAdminReadRequest {
    /** CP 查询表达式。 */
    private final String query;
    /** 读一致性等级名，可能为空串（默认 READ_INDEX）。 */
    private final String consistency;

    /**
     * 构造 CP 管理读请求。
     *
     * @param query       CP 查询表达式，不能为空白
     * @param consistency 读一致性等级名，可为 null/空白（使用 CP 默认值）
     */
    public CpAdminReadRequest(String query, String consistency) {
        if (query == null || query.trim().isEmpty()) {
            throw new IllegalArgumentException("query must not be empty");
        }
        this.query = query.trim();
        this.consistency = consistency == null ? "" : consistency.trim();
    }

    /** @return CP 查询表达式 */
    public String query() {
        return query;
    }

    /** @return 读一致性等级名（可能为空串） */
    public String consistency() {
        return consistency;
    }
}
