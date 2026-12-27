package com.meepio.middleware.weaver.sdk.subscription;

/**
 * 订阅句柄：代表一次 {@code subscribe(serviceKey, listener)} 注册关系。
 *
 * <p>语用约定：</p>
 * <ul>
 *   <li>{@link #unsubscribe()} 幂等；取消最后一个监听器时 SDK 会关闭该服务的订阅流并清理订阅资源；</li>
 *   <li>句柄不持有服务视图，业务如需当前视图应调用客户端的 {@code getServiceView} 或等待监听器回调；</li>
 *   <li>{@link #isActive()} 仅表示该监听器当前是否仍绑定在活跃订阅上，不代表底层推送流此刻一定在线
 *       （断线重连期间监听器仍保持绑定，重连成功后会自动恢复推送）。</li>
 * </ul>
 */
public interface SubscriptionHandle {
    /**
     * 取消本次订阅。幂等；取消后不会再收到该监听器的回调。
     */
    void unsubscribe();

    /**
     * @return 监听器是否仍绑定在活跃订阅上
     */
    boolean isActive();
}
