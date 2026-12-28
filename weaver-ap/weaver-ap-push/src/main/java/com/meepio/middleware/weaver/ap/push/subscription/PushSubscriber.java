package com.meepio.middleware.weaver.ap.push.subscription;

import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

/**
 * 单个客户端订阅连接的抽象：推送引擎只负责把最新完整服务快照交给订阅者，
 * 由订阅者自行决定如何编码、排队与发送（通常是非阻塞地投递到连接级发送邮箱）。
 * <p>
 * 契约要求：
 * <ul>
 *   <li>实现必须<strong>非阻塞</strong>：{@link #offer(ClientServiceSnapshot)} 只做内存入队/覆盖，
 *       不得同步执行网络发送或等待客户端读取，避免慢消费者拖住推送分发线程；</li>
 *   <li>同一服务的快照对象会被分发给多个订阅者共享，订阅者不得修改快照内容；</li>
 *   <li>订阅者需要自行处理队列溢出（丢弃旧快照并标记 needSnapshot），并保证连接关闭后幂等忽略后续推送。</li>
 * </ul>
 */
public interface PushSubscriber {
    /** 返回订阅者唯一标识（用于日志与诊断）。 */
    String subscriberId();

    /** 返回该订阅连接关注的服务键。 */
    ServiceKey serviceKey();

    /**
     * 返回该订阅连接的集群过滤条件；空串表示不按 cluster 过滤（接收全部集群实例）。
     *
     * @return 集群过滤条件，非 null
     */
    default String clusterFilter() {
        return "";
    }

    /**
     * 接收一份最新的客户端可见完整服务快照；实现必须非阻塞且幂等。
     *
     * @param snapshot 当前服务视图快照（不可变，可安全跨线程共享）
     */
    void offer(ClientServiceSnapshot snapshot);
}
