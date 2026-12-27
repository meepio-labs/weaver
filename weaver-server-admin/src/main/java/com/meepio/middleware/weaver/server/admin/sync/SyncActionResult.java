package com.meepio.middleware.weaver.server.admin.sync;

import com.meepio.middleware.weaver.server.admin.service.ServiceId;

/**
 * 受控同步动作执行结果（触发摘要校验 / 触发快照对齐）。
 *
 * <p>动作只负责把任务投递到数据面调度器，不在管理请求线程内等待同步完成；结果中的
 * {@code accepted} 表示任务是否被受理，{@code affectedPeers} 表示投递/登记的对端数量。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class SyncActionResult {
    /** 动作名称。 */
    private final String action;
    /** 目标服务。 */
    private final ServiceId service;
    /** 是否已受理。 */
    private final boolean accepted;
    /** 涉及对端数量。 */
    private final int affectedPeers;
    /** 结果说明。 */
    private final String message;

    /**
     * 构造动作结果。
     *
     * @param action        动作名称，不能为空
     * @param service       目标服务，不能为空
     * @param accepted      是否受理
     * @param affectedPeers 涉及对端数量，非负
     * @param message       结果说明，可为 null
     */
    public SyncActionResult(String action, ServiceId service, boolean accepted, int affectedPeers, String message) {
        if (action == null || action.trim().isEmpty()) {
            throw new IllegalArgumentException("action must not be empty");
        }
        if (service == null) {
            throw new IllegalArgumentException("service must not be null");
        }
        if (affectedPeers < 0) {
            throw new IllegalArgumentException("affectedPeers must not be negative: " + affectedPeers);
        }
        this.action = action;
        this.service = service;
        this.accepted = accepted;
        this.affectedPeers = affectedPeers;
        this.message = message == null ? "" : message;
    }

    /** @return 动作名称 */
    public String action() { return action; }
    /** @return 目标服务 */
    public ServiceId service() { return service; }
    /** @return 是否受理 */
    public boolean accepted() { return accepted; }
    /** @return 涉及对端数量 */
    public int affectedPeers() { return affectedPeers; }
    /** @return 结果说明 */
    public String message() { return message; }
}
