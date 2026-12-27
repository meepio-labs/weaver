package com.meepio.middleware.weaver.ap.push.subscription;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * 订阅连接注册表：维护 {@code ServiceKey → 订阅者集合} 的在线索引，供推送引擎按服务扇出。
 * <p>
 * 并发设计：
 * <ul>
 *   <li>外层按服务键分桶使用 {@link ConcurrentHashMap}，不同服务的订阅/退订互不竞争；</li>
 *   <li>桶内使用 {@link CopyOnWriteArraySet}，读多写少，推送分发时无需加锁、不会因并发订阅变更抛异常；</li>
 *   <li>{@link #subscribersOf(ServiceKey)} 返回当前快照列表，调用方遍历期间不受并发增删影响。</li>
 * </ul>
 * 约束：订阅连接的生命周期由 gRPC 流控制，流结束/取消时必须调用 {@link #remove(PushSubscriber)}，
 * 否则会残留到进程退出造成内存泄漏与无效推送。
 */
public final class SubscriptionRegistry {
    /** 服务键 → 该服务的在线订阅者集合。 */
    private final ConcurrentHashMap<ServiceKey, CopyOnWriteArraySet<PushSubscriber>> byService =
            new ConcurrentHashMap<ServiceKey, CopyOnWriteArraySet<PushSubscriber>>();

    /**
     * 注册一个订阅连接；同一实例重复注册幂等。
     *
     * @param subscriber 订阅者，不能为空
     */
    public void add(PushSubscriber subscriber) {
        Objects.requireNonNull(subscriber, "subscriber");
        ServiceKey key = Objects.requireNonNull(subscriber.serviceKey(), "serviceKey");
        CopyOnWriteArraySet<PushSubscriber> set = byService.get(key);
        if (set == null) {
            CopyOnWriteArraySet<PushSubscriber> created = new CopyOnWriteArraySet<PushSubscriber>();
            CopyOnWriteArraySet<PushSubscriber> raced = byService.putIfAbsent(key, created);
            set = raced == null ? created : raced;
        }
        set.add(subscriber);
    }

    /**
     * 注销订阅连接；不存在时静默忽略，服务桶为空时顺手清理避免空桶残留。
     *
     * @param subscriber 订阅者
     */
    public void remove(PushSubscriber subscriber) {
        if (subscriber == null) {
            return;
        }
        ServiceKey key = subscriber.serviceKey();
        CopyOnWriteArraySet<PushSubscriber> set = byService.get(key);
        if (set == null) {
            return;
        }
        set.remove(subscriber);
        if (set.isEmpty()) {
            // 仅当桶仍指向同一个空集合时移除，避免误删并发新建的桶。
            byService.remove(key, set);
        }
    }

    /**
     * 返回指定服务当前订阅者的只读快照列表（无订阅时返回空列表）。
     * 调用方可在无锁状态下安全遍历，不受并发增删影响。
     */
    public List<PushSubscriber> subscribersOf(ServiceKey serviceKey) {
        CopyOnWriteArraySet<PushSubscriber> set = byService.get(serviceKey);
        if (set == null || set.isEmpty()) {
            return Collections.emptyList();
        }
        return new ArrayList<PushSubscriber>(set);
    }

    /** 返回当前全部订阅连接数量（跨服务求和），用于监控与测试。 */
    public int size() {
        int total = 0;
        for (CopyOnWriteArraySet<PushSubscriber> set : byService.values()) {
            total += set.size();
        }
        return total;
    }

    /** 返回当前有订阅者的服务数量，用于监控与测试。 */
    public int serviceCount() {
        return byService.size();
    }
}
