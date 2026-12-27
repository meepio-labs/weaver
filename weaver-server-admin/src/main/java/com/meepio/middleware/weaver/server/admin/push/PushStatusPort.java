package com.meepio.middleware.weaver.server.admin.push;

/**
 * 推送状态只读端口：由服务端组合根读取订阅注册表与推送合并队列统计。
 *
 * <p>实现约束：只读、无副作用、线程安全；不得在管理请求线程内等待推送发送队列或做 flush 操作。</p>
 *
 * @since 0.1.0
 */
public interface PushStatusPort {
    /**
     * 采集当前推送状态快照。
     *
     * @return 推送状态视图，永不为 null
     */
    PushStatusView status();
}
