package com.meepio.middleware.weaver.server.admin.instance;

/**
 * 实例查询视图模式（设计 §12.4 服务目录与实例页面）。
 *
 * <p>管理面必须把「业务合并视图」与「内部调试视图」明确分开，避免把内部 anchor、epoch/seq、
 * 墓碑等字段误当作业务可见数据：</p>
 * <ul>
 *   <li>{@link #CLIENT_MERGED}：与 SDK 收到的合并视图口径一致，过滤墓碑并投影 CP 持久实例与策略；</li>
 *   <li>{@link #INTERNAL_DEBUG}：AP 内部账本视图，包含墓碑、来源节点、epoch/seq 与健康 overlay 明细，
 *       仅用于排障，不能作为业务路由依据。</li>
 * </ul>
 *
 * <p>线程安全：枚举常量不可变。</p>
 *
 * @since 0.1.0
 */
public enum InstanceViewMode {
    /** 业务合并视图（默认）。 */
    CLIENT_MERGED,
    /** 内部调试视图（含墓碑与内部版本字段）。 */
    INTERNAL_DEBUG;

    /**
     * 解析查询参数中的视图模式名称。
     *
     * <p>约定：空值默认 {@link #CLIENT_MERGED}；显式传入 {@code internal}/{@code debug} 才进入
     * 内部调试视图；其他未知值立即失败，避免把拼写错误静默当成业务视图或暴露内部字段。</p>
     *
     * @param raw 原始参数值，可为 null/空
     * @return 解析后的视图模式
     * @throws IllegalArgumentException 无法识别的模式值
     */
    public static InstanceViewMode parse(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            return CLIENT_MERGED;
        }
        String normalized = raw.trim().toLowerCase(java.util.Locale.ROOT);
        if ("merged".equals(normalized) || "client".equals(normalized)) {
            return CLIENT_MERGED;
        }
        if ("internal".equals(normalized) || "debug".equals(normalized)) {
            return INTERNAL_DEBUG;
        }
        throw new IllegalArgumentException("unknown instance view mode: " + raw);
    }
}
