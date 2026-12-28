package com.meepio.middleware.weaver.cp.view.projection;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.view.watch.CpViewChange;
import com.meepio.middleware.weaver.cp.view.watch.CpViewListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * CP 投影缓存：把状态机每次 apply 的结果投影为按服务隔离的只读视图。
 *
 * <p>核心规则（对齐设计 §8.4 的 cpRev 语义）：</p>
 * <ol>
 *   <li>{@code cpRev} 按服务维护，取该服务投影最近一次变更时的 Raft appliedIndex；</li>
 *   <li>只有 {@code affectedServices} 中的服务才重建投影并推进 {@code cpRev}；
 *       无关服务的投影与版本原样保留，不触发重算与下游通知；</li>
 *   <li>整体视图通过 volatile 引用替换发布，读路径无锁；写路径（apply）串行，
 *       由状态机 apply 顺序保证不会并发进入。</li>
 * </ol>
 *
 * <p>不可变性保证：发布出去的 {@link CpViewState} 与 {@link CpServiceProjection} 都是不可变对象，
 * 读方可以安全持有引用，不会观察到部分更新的中间状态。</p>
 */
public final class CpProjectionCache {
    /** 日志记录器：用于记录监听器回调异常，避免单个监听器影响状态机 apply 与其它监听器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(CpProjectionCache.class);

    /** 当前发布的不可变视图状态。 */
    private volatile CpViewState state = CpViewState.empty();
    /** 监听器列表；读多写少，使用写时复制列表保证遍历不加锁。 */
    private final CopyOnWriteArrayList<CpViewListener> listeners = new CopyOnWriteArrayList<CpViewListener>();

    /**
     * 应用一次状态机 apply 结果，重建受影响服务投影并通知监听器。
     *
     * <p>流程：</p>
     * <ol>
     *   <li>校验 appliedIndex 不回退（Raft apply 顺序天然单调，回退属于调用方错误）；</li>
     *   <li>复制上一版服务投影，仅对 {@code affectedServices} 从新状态快照重建；</li>
     *   <li>若某受影响服务已无持久实例且无策略，则从服务投影中移除；</li>
     *   <li>发布新 {@link CpViewState} 引用，再按顺序通知监听器。</li>
     * </ol>
     *
     * @param appliedIndex      本次 apply 的 Raft appliedIndex
     * @param affectedServices  本次 apply 实际影响的服务键集合，可为空集合
     * @param snapshot          本次 apply 后的完整 CP 状态快照，不能为空
     */
    public void apply(long appliedIndex, Set<CpServiceKey> affectedServices, CpStateSnapshot snapshot) {
        Objects.requireNonNull(affectedServices, "affectedServices");
        Objects.requireNonNull(snapshot, "snapshot");
        CpViewChange change;
        synchronized (this) {
            CpViewState previous = this.state;
            if (appliedIndex < previous.appliedIndex()) {
                throw new IllegalStateException("appliedIndex must not regress: " + appliedIndex
                        + " < " + previous.appliedIndex());
            }
            TreeSet<CpServiceKey> affected = new TreeSet<CpServiceKey>(affectedServices);
            TreeMap<CpServiceKey, CpServiceProjection> services =
                    new TreeMap<CpServiceKey, CpServiceProjection>(previous.services());
            for (CpServiceKey serviceKey : affected) {
                Map<?, ?> instances = snapshot.persistentInstancesOf(serviceKey);
                boolean hasPolicy = snapshot.servicePolicies().containsKey(serviceKey);
                if (instances.isEmpty() && !hasPolicy) {
                    // 服务已无 CP 数据（例如最后一条持久实例被删除）：保留空投影墓碑并推进 cpRev，
                    // 保证客户端 (apRev, cpRev) 版本比较能接受删除快照；目录查询按 hasVisibleData() 过滤。
                    services.put(serviceKey, CpServiceProjection.tombstone(serviceKey, appliedIndex));
                    continue;
                }
                CpServiceProjection projection = CpServiceProjection.of(serviceKey, appliedIndex,
                        snapshot.persistentInstancesOf(serviceKey),
                        snapshot.servicePolicies().get(serviceKey),
                        snapshot.namespaceConfig(serviceKey.namespace()).orElse(null),
                        snapshot.resolveQuotaPolicy(serviceKey.namespace(), serviceKey.serviceName()).orElse(null));
                services.put(serviceKey, projection);
            }
            CpViewState next = new CpViewState(appliedIndex, services, snapshot.namespaces(),
                    snapshot.aclEntries(), snapshot.quotaPolicies(), snapshot.probePolicies());
            this.state = next;
            change = CpViewChange.of(appliedIndex, affected, next);
        }
        // 监听器回调放在 synchronized 块之外，避免回调慢/重入拖住后续 apply；异常隔离，不影响其它监听器。
        if (!change.affectedServices().isEmpty()) {
            notifyListeners(change);
        }
    }

    /**
     * 用完整 CP 状态机快照重建全部服务投影（快照恢复 / 节点冷启动 / Follower 落后安装快照）。
     *
     * <p>与 {@link #apply} 的增量重建不同，本方法只在安装 Raft 快照时调用：</p>
     * <ol>
     *   <li>按快照内 {@code servicePolicies} 与持久实例所属服务计算全集；</li>
     *   <li>对全集中的每个服务以快照 {@code appliedIndex} 作为 {@code cpRev} 重建投影；</li>
     *   <li>整体替换视图引用；快照索引小于当前索引时拒绝安装（属于调用序号错误，防止回退）；</li>
     *   <li>对变化的服务集合通知监听器，供 CP Watch / 合并视图消费者刷新。</li>
     * </ol>
     *
     * @param snapshot 完整 CP 状态快照，不能为空
     */
    public void install(CpStateSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        long appliedIndex = snapshot.appliedIndex();
        // 先计算快照全量服务集合（有序，保证投影构建与后续通知顺序稳定）。
        TreeSet<CpServiceKey> allServices = new TreeSet<CpServiceKey>();
        allServices.addAll(snapshot.servicePolicies().keySet());
        for (CpInstanceKey instanceKey : snapshot.persistentInstances().keySet()) {
            allServices.add(instanceKey.serviceKey());
        }
        TreeMap<CpServiceKey, CpServiceProjection> services = new TreeMap<CpServiceKey, CpServiceProjection>();
        for (CpServiceKey serviceKey : allServices) {
            services.put(serviceKey, CpServiceProjection.of(serviceKey, appliedIndex,
                    snapshot.persistentInstancesOf(serviceKey),
                    snapshot.servicePolicies().get(serviceKey),
                    snapshot.namespaceConfig(serviceKey.namespace()).orElse(null),
                    snapshot.resolveQuotaPolicy(serviceKey.namespace(), serviceKey.serviceName()).orElse(null)));
        }
        CpViewChange change;
        synchronized (this) {
            CpViewState previous = this.state;
            if (appliedIndex < previous.appliedIndex()) {
                throw new IllegalStateException("snapshot appliedIndex must not regress: " + appliedIndex
                        + " < " + previous.appliedIndex());
            }
            // 旧视图中已有但新快照里已无 CP 数据的服务：保留空投影墓碑并推进到快照 appliedIndex，
            // 防止安装快照后这些服务的 cpRev 回退为 0 导致客户端拒绝删除后的视图。
            for (CpServiceKey oldKey : previous.services().keySet()) {
                if (!services.containsKey(oldKey)) {
                    services.put(oldKey, CpServiceProjection.tombstone(oldKey, appliedIndex));
                }
            }
            // 通知集合 = 快照中的全部服务 ∪ 旧视图中已存在的服务（覆盖“快照里已删除”的服务）。
            TreeSet<CpServiceKey> affected = new TreeSet<CpServiceKey>(allServices);
            affected.addAll(previous.services().keySet());
            CpViewState next = new CpViewState(appliedIndex, services, snapshot.namespaces(),
                    snapshot.aclEntries(), snapshot.quotaPolicies(), snapshot.probePolicies());
            this.state = next;
            change = CpViewChange.of(appliedIndex, affected, next);
        }
        // 回调放在锁外，避免监听器阻塞其它读/写路径；异常隔离由 notifyListeners 保证。
        if (!change.affectedServices().isEmpty()) {
            notifyListeners(change);
        }
    }

    /**
     * 注册变更监听器；重复注册同一实例会被去重。
     *
     * @param listener 监听器，不能为空
     */
    public void addListener(CpViewListener listener) {
        listeners.addIfAbsent(Objects.requireNonNull(listener, "listener"));
    }

    /**
     * 移除变更监听器。
     *
     * @param listener 监听器
     */
    public void removeListener(CpViewListener listener) {
        if (listener != null) {
            listeners.remove(listener);
        }
    }

    /** @return 当前发布的不可变视图状态 */
    public CpViewState state() {
        return state;
    }

    /** @return 当前最近应用的 appliedIndex */
    public long appliedIndex() {
        return state.appliedIndex();
    }

    /** 顺序通知监听器；单个监听器异常只记录日志，不中断其他监听器或调用方。 */
    private void notifyListeners(CpViewChange change) {
        for (CpViewListener listener : listeners) {
            try {
                listener.onCpViewChanged(change);
            } catch (RuntimeException e) {
                LOGGER.warn("cp view listener failed: {}", listener.getClass().getName(), e);
            }
        }
    }
}
