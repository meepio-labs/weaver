package com.meepio.middleware.weaver.server.admin.health;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 节点健康/就绪只读视图（不可变值对象）。
 *
 * <p>字段语义：</p>
 * <ul>
 *   <li>{@code alive}：进程存活（管理 HTTP 能响应即 true）；</li>
 *   <li>{@code ready}：所有启用组件均就绪（{@code checks} 中不存在 {@code DOWN}）；</li>
 *   <li>{@code status}：综合状态名（{@code UP}/{@code DOWN}）；</li>
 *   <li>{@code checks}：组件名 → 状态名（{@code UP}/{@code DOWN}）有序不可变映射；</li>
 *   <li>{@code capturedAtMs}：采集时间（注入时钟毫秒）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class HealthView {
    /** 就绪状态名：全部检查通过。 */
    public static final String STATUS_UP = "UP";
    /** 就绪状态名：任一检查失败或进程不存活。 */
    public static final String STATUS_DOWN = "DOWN";

    /** 节点 ID（仅展示标识）。 */
    private final String nodeId;
    /** 是否存活。 */
    private final boolean alive;
    /** 是否就绪。 */
    private final boolean ready;
    /** 综合状态名。 */
    private final String status;
    /** 组件检查结果（按名称排序，不可变）。 */
    private final Map<String, String> checks;
    /** 采集时间（毫秒）。 */
    private final long capturedAtMs;

    /**
     * 构造健康视图。
     *
     * @param nodeId       节点 ID，不能为空
     * @param alive        是否存活
     * @param ready        是否就绪
     * @param status       综合状态名，不能为空
     * @param checks       组件检查结果，可为 null
     * @param capturedAtMs 采集时间
     */
    public HealthView(String nodeId, boolean alive, boolean ready, String status, Map<String, String> checks,
                      long capturedAtMs) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        if (status == null || status.trim().isEmpty()) {
            throw new IllegalArgumentException("status must not be empty");
        }
        this.nodeId = nodeId;
        this.alive = alive;
        this.ready = ready;
        this.status = status;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (checks != null) {
            for (Map.Entry<String, String> entry : checks.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    continue;
                }
                copy.put(entry.getKey(), entry.getValue());
            }
        }
        this.checks = Collections.unmodifiableMap(copy);
        this.capturedAtMs = capturedAtMs;
    }

    /** @return 节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return 是否存活 */
    public boolean alive() {
        return alive;
    }

    /** @return 是否就绪 */
    public boolean ready() {
        return ready;
    }

    /** @return 综合状态名 */
    public String status() {
        return status;
    }

    /** @return 组件检查结果（有序不可变） */
    public Map<String, String> checks() {
        return checks;
    }

    /** @return 采集时间（毫秒） */
    public long capturedAtMs() {
        return capturedAtMs;
    }
}
