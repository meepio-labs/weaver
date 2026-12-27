package com.meepio.middleware.weaver.sdk.subscription;

import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;

/**
 * 服务视图监听器：当订阅服务的基线快照或后续完整快照推送被 SDK 接受时回调。
 *
 * <p>语义与线程约定：</p>
 * <ul>
 *   <li>回调参数是完整、不可变的客户端合并视图快照（{@link ServiceViewSnapshot}），
 *       业务侧应直接整体替换本地视图，不需要也不应该做增量合并；</li>
 *   <li>同一服务的回调在 SDK 内部单线程回调执行器中按版本顺序串行执行，
 *       不会并发调用同一个监听器；同一版本重复到达会被 SDK 去重；</li>
 *   <li>回调内禁止执行阻塞操作（同步 RPC、长时间 IO、sleep），否则会阻塞其它服务的监听器通知；
 *       需要耗时处理时应把快照投递到业务线程池；</li>
 *   <li>监听器抛出的运行时异常会被 SDK 捕获并记录日志，不会终止订阅流，也不会影响其它监听器。</li>
 * </ul>
 */
public interface ServiceViewListener {
    /**
     * 收到服务视图快照。
     *
     * @param snapshot 完整服务视图快照（非空、不可变）
     */
    void onServiceView(ServiceViewSnapshot snapshot);
}
