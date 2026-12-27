package com.meepio.middleware.weaver.ap.core.listener;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

/**
 * 服务级 AP 状态变更监听器：当某个服务的 AP 视图真正发生变化、{@code apRev} 推进后触发。
 * <p>
 * 触发时机与语义：
 * <ul>
 *   <li>注册、注销、元数据更新、健康翻转、远端变更应用、epoch 重置等导致服务视图变化的操作；</li>
 *   <li>幂等重注册、心跳续租、日志截断、墓碑水位推进等不改变客户端可见视图的操作不会触发；</li>
 *   <li>回调参数携带服务键与推进后的最新 {@code apRev}，供下游做 dirty 合并与版本去重。</li>
 * </ul>
 * <p>
 * 线程与性能契约：监听器在 AP 状态分片的同步方法内被调用，因此实现<strong>必须非阻塞</strong>，
 * 只允许做 O(1) 的内存标记（例如写入合并窗口或投递到无界非阻塞邮箱）；
 * 严禁在回调中执行 RPC、磁盘 IO、sleep 或等待其他锁。
 * 监听器抛出的任何异常都会被引擎吞掉，不能影响 AP 写路径的正确性与可用性。
 */
@FunctionalInterface
public interface ServiceChangeListener {
    /**
     * 某个服务的 AP 视图发生变化。
     *
     * @param serviceKey 发生变化的服务键
     * @param apRev      变更后的服务级 AP 本地版本（单调递增）
     */
    void onServiceChanged(ServiceKey serviceKey, long apRev);
}
