package com.meepio.middleware.weaver.server.admin.push;

/**
 * 推送状态只读视图（设计 §12.4 会话与推送页面）。
 *
 * <p>口径：订阅连接数来自订阅注册表；待推送服务数为合并队列中尚未 flush 的服务数量；
 * 该视图不包含任何推送内容或订阅者身份，避免管理面暴露业务流量明细。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class PushStatusView {
    /** 当前订阅连接数量。 */
    private final int subscriptionCount;
    /** 当前被订阅的服务数量。 */
    private final int subscribedServiceCount;
    /** 当前合并队列中待推送的服务数量。 */
    private final int pendingPushServices;
    /** 当前节点会话数量（含 DISCONNECTED）。 */
    private final int sessionCount;
    /** 视图采集时间（注入时钟毫秒）。 */
    private final long capturedAtMs;

    /**
     * 构造不可变推送状态视图。
     *
     * @param subscriptionCount      订阅连接数，非负
     * @param subscribedServiceCount 被订阅服务数，非负
     * @param pendingPushServices    待推送服务数，非负
     * @param sessionCount           会话数，非负
     * @param capturedAtMs           采集时间
     */
    public PushStatusView(int subscriptionCount, int subscribedServiceCount, int pendingPushServices,
                          int sessionCount, long capturedAtMs) {
        this.subscriptionCount = nonNegative(subscriptionCount, "subscriptionCount");
        this.subscribedServiceCount = nonNegative(subscribedServiceCount, "subscribedServiceCount");
        this.pendingPushServices = nonNegative(pendingPushServices, "pendingPushServices");
        this.sessionCount = nonNegative(sessionCount, "sessionCount");
        this.capturedAtMs = capturedAtMs;
    }

    /** 校验非负计数。 */
    private static int nonNegative(int value, String field) {
        if (value < 0) {
            throw new IllegalArgumentException(field + " must not be negative: " + value);
        }
        return value;
    }

    /** @return 订阅连接数 */
    public int subscriptionCount() { return subscriptionCount; }
    /** @return 被订阅服务数 */
    public int subscribedServiceCount() { return subscribedServiceCount; }
    /** @return 待推送服务数 */
    public int pendingPushServices() { return pendingPushServices; }
    /** @return 会话数 */
    public int sessionCount() { return sessionCount; }
    /** @return 采集时间 */
    public long capturedAtMs() { return capturedAtMs; }
}
