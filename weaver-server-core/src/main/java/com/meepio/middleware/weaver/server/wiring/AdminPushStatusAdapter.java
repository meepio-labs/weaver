package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.push.PushStatusPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;

import java.util.Objects;

/**
 * 推送状态只读端口适配器：聚合订阅注册表、推送合并队列与本地会话表计数。
 *
 * <p>口径说明：</p>
 * <ul>
 *   <li>{@code subscriptionCount}：订阅注册表中的订阅者（连接订阅）总数；</li>
 *   <li>{@code subscribedServiceCount}：当前被至少一个订阅者关注的服务数量；</li>
 *   <li>{@code pendingPushServices}：推送合并队列中尚未 flush 的服务数量，仅读队列计数，不触发 flush；</li>
 *   <li>{@code sessionCount}：本地会话总数（含 DISCONNECTED）。</li>
 * </ul>
 *
 * <p>本适配器不输出任何推送内容、订阅者身份或会话凭据，避免管理面暴露业务流量明细。</p>
 *
 * <p>线程安全：无内部可变状态，全部委托给线程安全组件。</p>
 *
 * @since 0.1.0
 */
public final class AdminPushStatusAdapter implements PushStatusPort {
    /** 本地 AP 引擎（读取会话总数）。 */
    private final ApEngine engine;
    /** 订阅注册表（读取订阅连接数与服务数）。 */
    private final SubscriptionRegistry subscriptions;
    /** 推送分发器（只读待推送服务计数，不触发 flush）。 */
    private final PushDispatcher dispatcher;
    /** 注入时钟（视图采集时间）。 */
    private final Clock clock;

    /**
     * 构造推送状态适配器。
     *
     * @param engine        AP 引擎，不能为空
     * @param subscriptions 订阅注册表，不能为空
     * @param dispatcher    推送分发器，不能为空
     * @param clock         注入时钟，不能为空
     */
    public AdminPushStatusAdapter(ApEngine engine, SubscriptionRegistry subscriptions,
                                  PushDispatcher dispatcher, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 采集当前推送状态快照。
     *
     * <p>执行顺序：读取订阅计数 → 读取待推送服务计数 → 读取会话总数 → 填充采集时间，
     * 全程只读不阻塞、不修改任何推送队列状态。</p>
     *
     * @return 推送状态视图，永不为 null
     */
    @Override
    public PushStatusView status() {
        int subscriptionCount = subscriptions.size();
        int subscribedServiceCount = subscriptions.serviceCount();
        int pendingPushServices = dispatcher.pendingServices();
        int sessionCount = engine.sessions().size();
        return new PushStatusView(subscriptionCount, subscribedServiceCount, pendingPushServices,
                sessionCount, clock.currentTimeMillis());
    }
}
