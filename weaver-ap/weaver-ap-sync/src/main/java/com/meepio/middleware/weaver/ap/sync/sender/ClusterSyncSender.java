package com.meepio.middleware.weaver.ap.sync.sender;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.changelog.OriginChangeLog;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 集群变更主动推送器：按 {@code (peer, service)} 维护发送游标与有界待发送队列，
 * 把本节点 origin 变更日志批量推送给对等节点（ClusterSync 双向流）。
 * <p>
 * 关键约束（设计文档 §7.3 / 慢 peer 策略）：
 * <ul>
 *   <li><b>绝不阻塞本地写</b>：本类只读取内存中的不可变 origin 日志并做有界队列操作，</li>
 *   <li><b>慢 peer 保护</b>：队列已满时直接丢弃当前积压、标记待补拉，并通过一个
 *       {@code truncated=true} 控制批次促使对端升级内部快照，避免内存无限堆积；</li>
 *   <li><b>日志截断适配</b>：发送起点已被源端日志截断（pruned）时，不再补发旧事件，
 *       直接发送截断标记批次，让对端走快照对齐；</li>
 *   <li><b>epoch 隔离</b>：本节点 epoch 变化时清空游标与队列，从头按新流发送。</li>
 * </ul>
 * 线程安全：每个游标独立加锁；{@link #pump} 可在调度线程重复调用。
 */
public final class ClusterSyncSender {
    /** AP 引擎：提供本地 origin 日志与本地 epoch/nodeId。 */
    private final ApEngine engine;
    /** 全局配置：单批条数、peer 队列容量。 */
    private final RegistryConfig config;
    /** 注入时钟，用于诊断时间戳（当前不参与游标裁决）。 */
    private final Clock clock;
    /** (peer, service) → 发送游标与队列。 */
    private final ConcurrentHashMap<PeerServiceKey, PeerCursor> cursors =
            new ConcurrentHashMap<PeerServiceKey, PeerCursor>();
    /** (peer, service) → 是否处于待补拉（需要摘要/快照兜底）状态。 */
    private final Set<PeerServiceKey> repairPending = Collections.newSetFromMap(
            new ConcurrentHashMap<PeerServiceKey, Boolean>());

    /** 构造发送器。 */
    public ClusterSyncSender(ApEngine engine, RegistryConfig config, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 推进一次向指定对端、指定服务的变更推送：先补充本地发送队列，再逐批通过
     * {@link SyncTransport#pushBatch(String, SyncBatch)} 推送。RPC/入队在游标锁外执行，
     * 避免慢 peer 拖慢其他服务。
     *
     * @param peer       对端节点 ID
     * @param serviceKey 服务键
     * @param transport  同步传输实现
     * @return 本次推进结果
     */
    public PumpOutcome pump(String peer, ServiceKey serviceKey, SyncTransport transport) {
        Objects.requireNonNull(peer, "peer");
        Objects.requireNonNull(serviceKey, "serviceKey");
        Objects.requireNonNull(transport, "transport");
        PeerServiceKey key = new PeerServiceKey(peer, serviceKey);
        PeerCursor cursor = cursorFor(key);
        // 阶段 1：在游标锁内补充待发送队列（纯内存操作，RBAC/日志读取不涉及网络）。
        boolean dropped;
        synchronized (cursor) {
            dropped = fillOutboxLocked(peer, serviceKey, cursor);
        }
        // 阶段 2：在锁外逐批推送，避免网络/对端阻塞持锁时间。
        int sent = 0;
        boolean failed = false;
        while (true) {
            SyncBatch next;
            synchronized (cursor) {
                next = cursor.outbox.pollFirst();
            }
            if (next == null) {
                break;
            }
            if (!transport.pushBatch(peer, next)) {
                // 推送失败：批次放回队首，下次调度重试；同时标记待补拉，摘要校验兜底。
                synchronized (cursor) {
                    cursor.outbox.addFirst(next);
                }
                repairPending.add(key);
                failed = true;
                break;
            }
            sent++;
        }
        if (failed) {
            return PumpOutcome.PUSH_FAILED;
        }
        if (dropped) {
            return PumpOutcome.QUEUE_FULL_DROPPED;
        }
        return sent > 0 ? PumpOutcome.SENT : PumpOutcome.IDLE;
    }

    /**
     * 在游标锁内把本地 origin 日志增量装入有界队列。
     *
     * @return true 表示因队列已满发生过“丢弃 + 标记待补拉”
     */
    private boolean fillOutboxLocked(String peer, ServiceKey serviceKey, PeerCursor cursor) {
        long localEpoch = engine.localEpoch();
        if (cursor.epoch != localEpoch) {
            // 本节点 epoch 变更（重启后新流）：清空旧游标与残留批次。
            cursor.epoch = localEpoch;
            cursor.sentSeq = 0L;
            cursor.forceTruncated = false;
            cursor.outbox.clear();
        }
        if (!engine.serviceKeys().contains(serviceKey)) {
            return false;
        }
        int capacity = config.clusterSyncPeerQueueCapacity();
        boolean queueFullDrop = false;
        if (cursor.outbox.size() >= capacity) {
            // 慢 peer：队列已满，丢弃当前积压并标记待补拉；后续用截断标记促使对端拉快照。
            cursor.outbox.clear();
            OriginChangeLog view = engine.originLogView(serviceKey);
            cursor.sentSeq = view.latestSeq();
            cursor.forceTruncated = true;
            queueFullDrop = true;
            repairPending.add(new PeerServiceKey(peer, serviceKey));
        }
        if (cursor.forceTruncated && cursor.outbox.size() < capacity) {
            OriginChangeLog view = engine.originLogView(serviceKey);
            cursor.outbox.addLast(new SyncBatch(engine.localSourceNodeId(), localEpoch, serviceKey,
                    Collections.emptyList(), true, view.oldestSeq(), view.latestSeq(),
                    view.prunedThroughSeq()));
            cursor.forceTruncated = false;
        }
        while (cursor.outbox.size() < capacity) {
            OriginChangeLog.PullResult pull = engine.pullOrigin(serviceKey, cursor.sentSeq,
                    config.clusterSyncBatchMaxEvents());
            if (pull.truncated()) {
                // 发送起点已被源端截断：不能增量补发，改为发送截断标记促对端升级快照。
                cursor.sentSeq = pull.latestSeq();
                cursor.forceTruncated = false;
                cursor.outbox.addLast(new SyncBatch(engine.localSourceNodeId(), localEpoch, serviceKey,
                        Collections.emptyList(), true, pull.oldestSeq(), pull.latestSeq(),
                        pull.prunedThroughSeq()));
                break;
            }
            if (pull.events().isEmpty()) {
                break;
            }
            SyncBatch batch = new SyncBatch(engine.localSourceNodeId(), localEpoch, serviceKey,
                    pull.events(), false, pull.oldestSeq(), pull.latestSeq(), pull.prunedThroughSeq());
            cursor.outbox.addLast(batch);
            cursor.sentSeq = pull.events().get(pull.events().size() - 1).seq();
        }
        return queueFullDrop;
    }

    /** 标记 (peer, service) 需要摘要/快照兜底补齐。 */
    public void markRepairPending(String peer, ServiceKey serviceKey) {
        repairPending.add(new PeerServiceKey(peer, serviceKey));
    }

    /** 查询 (peer, service) 是否待补拉。 */
    public boolean isRepairPending(String peer, ServiceKey serviceKey) {
        return repairPending.contains(new PeerServiceKey(peer, serviceKey));
    }

    /** 清除 (peer, service) 的待补拉标记（摘要对齐成功后调用）。 */
    public void clearRepairPending(String peer, ServiceKey serviceKey) {
        repairPending.remove(new PeerServiceKey(peer, serviceKey));
    }

    /** 返回当前所有待补拉键（诊断/调度用，返回副本）。 */
    public java.util.List<PeerServiceKey> pendingRepairKeys() {
        return new java.util.ArrayList<PeerServiceKey>(repairPending);
    }

    /** 下线对端时清理其全部游标与待补拉标记。 */
    public void removePeer(String peer) {
        cursors.entrySet().removeIf(entry -> entry.getKey().peer.equals(peer));
        repairPending.removeIf(key -> key.peer.equals(peer));
    }

    /** 当前发送游标位置（诊断/测试用）。 */
    public long sentSeq(String peer, ServiceKey serviceKey) {
        PeerCursor cursor = cursors.get(new PeerServiceKey(peer, serviceKey));
        if (cursor == null) {
            return 0L;
        }
        synchronized (cursor) {
            return cursor.sentSeq;
        }
    }

    /** 获取或创建游标。 */
    private PeerCursor cursorFor(PeerServiceKey key) {
        PeerCursor existing = cursors.get(key);
        if (existing != null) {
            return existing;
        }
        PeerCursor created = new PeerCursor();
        PeerCursor raced = cursors.putIfAbsent(key, created);
        return raced == null ? created : raced;
    }

    /** 单次推进结果。 */
    public enum PumpOutcome {
        /** 没有可发送事件。 */
        IDLE,
        /** 至少成功推送一个批次。 */
        SENT,
        /** 推送失败，批次保留待下次重试，已标记待补拉。 */
        PUSH_FAILED,
        /** 慢 peer 导致队列溢出，已丢弃积压并标记待补拉。 */
        QUEUE_FULL_DROPPED
    }

    /** (peer, service) 复合键。 */
    public static final class PeerServiceKey {
        /** 对端节点 ID。 */
        private final String peer;
        /** 服务键。 */
        private final ServiceKey serviceKey;

        /** 构造复合键。 */
        public PeerServiceKey(String peer, ServiceKey serviceKey) {
            this.peer = Objects.requireNonNull(peer, "peer");
            this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        }

        /** @return 对端节点 ID */
        public String peer() {
            return peer;
        }

        /** @return 服务键 */
        public ServiceKey serviceKey() {
            return serviceKey;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof PeerServiceKey)) {
                return false;
            }
            PeerServiceKey that = (PeerServiceKey) o;
            return peer.equals(that.peer) && serviceKey.equals(that.serviceKey);
        }

        @Override
        public int hashCode() {
            return Objects.hash(peer, serviceKey);
        }
    }

    /** 单 (peer, service) 发送游标（字段由自身 monitor 保护）。 */
    private static final class PeerCursor {
        /** 当前游标所属的本地 epoch。 */
        long epoch;
        /** 已成功入队/发送到本节点 origin 日志的最大 seq。 */
        long sentSeq;
        /** 下一次是否先发送 truncated 控制批次。 */
        boolean forceTruncated;
        /** 有界待发送队列。 */
        final ArrayDeque<SyncBatch> outbox = new ArrayDeque<SyncBatch>();
    }
}

