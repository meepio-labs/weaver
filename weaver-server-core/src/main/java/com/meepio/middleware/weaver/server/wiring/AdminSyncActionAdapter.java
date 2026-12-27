package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;
import com.meepio.middleware.weaver.server.cluster.ClusterRuntime;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 受控同步动作端口适配器：把管理面「触发摘要校验 / 受控触发快照对齐」映射到
 * {@link ClusterRuntime} 的异步任务投递，不在 HTTP 请求线程内执行任何对端 RPC。
 *
 * <p>语义约定：</p>
 * <ul>
 *   <li>摘要校验：沿用数据面「nodeId 字典序较小方发起」的规则，只统计实际会发起校验的
 *       存活对端数量作为 {@code affectedPeers}；</li>
 *   <li>快照对齐：向所有存活对端登记整源快照对齐请求，{@code affectedPeers} 为成功登记的对端数；</li>
 *   <li>集群运行时未启动时 {@code accepted=false}/{@code affectedPeers=0}，不抛异常，
 *       便于管理面返回可读的未受理结果；</li>
 *   <li>动作名称固定为 {@code digest-check} / {@code snapshot-sync}，与管理路由审计口径一致。</li>
 * </ul>
 *
 * <p>线程安全：无内部可变状态，可并发调用。</p>
 *
 * @since 0.1.0
 */
public final class AdminSyncActionAdapter implements SyncActionPort {
    /** 摘要校验动作名称。 */
    private static final String ACTION_DIGEST_CHECK = "digest-check";
    /** 快照对齐动作名称。 */
    private static final String ACTION_SNAPSHOT_SYNC = "snapshot-sync";

    /** 集群同步动作桥接接口：隔离 {@link ClusterRuntime} 具体类型，便于单测注入。 */
    interface ClusterSyncActions {
        /** @return 集群运行时是否已启动 */
        boolean isStarted();

        /** @return 当前存活对端节点 ID 快照（不含本节点） */
        List<String> livePeers();

        /** @return 摘要校验任务是否成功投递 */
        boolean triggerDigestCheck(ServiceKey serviceKey);

        /** @return 成功登记快照对齐请求的对端数量 */
        int requestSnapshotSync(ServiceKey serviceKey);
    }

    /** 集群同步动作桥接实现。 */
    private final ClusterSyncActions actions;
    /** 本节点 ID（用于摘要校验发起方方向判断）。 */
    private final String localNodeId;

    /**
     * 生产构造：直接桥接 {@link ClusterRuntime}。
     *
     * @param clusterRuntime 集群运行时，不能为空
     * @param localNodeId    本节点 ID，不能为空
     */
    public AdminSyncActionAdapter(final ClusterRuntime clusterRuntime, final String localNodeId) {
        this(requireRuntime(clusterRuntime), localNodeId);
    }

    /** 包装 {@link ClusterRuntime} 为非空同步动作桥接。 */
    private static ClusterSyncActions requireRuntime(final ClusterRuntime clusterRuntime) {
        Objects.requireNonNull(clusterRuntime, "clusterRuntime");
        return new ClusterSyncActions() {
            @Override
            public boolean isStarted() {
                return clusterRuntime.isStarted();
            }

            @Override
            public List<String> livePeers() {
                return clusterRuntime.livePeers();
            }

            @Override
            public boolean triggerDigestCheck(ServiceKey serviceKey) {
                return clusterRuntime.triggerDigestCheck(serviceKey);
            }

            @Override
            public int requestSnapshotSync(ServiceKey serviceKey) {
                return clusterRuntime.requestSnapshotSync(serviceKey);
            }
        };
    }

    /**
     * 包内测试构造：注入函数式集群动作桥接。
     *
     * @param actions     集群动作桥接，不能为空
     * @param localNodeId 本节点 ID，不能为空
     */
    AdminSyncActionAdapter(ClusterSyncActions actions, String localNodeId) {
        this.actions = Objects.requireNonNull(actions, "actions");
        if (localNodeId == null || localNodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("localNodeId must not be empty");
        }
        this.localNodeId = localNodeId;
    }

    /**
     * 触发指定服务的摘要校验与修复。
     *
     * @param service 目标服务，不能为空
     * @return 动作受理结果
     */
    @Override
    public SyncActionResult triggerDigestCheck(ServiceId service) {
        Objects.requireNonNull(service, "service");
        ServiceKey serviceKey = AdminSnapshotSupport.toServiceKey(service);
        // 先取存活对端快照，再投递任务；即使集群调度立即消费，也不影响本次受影响对端计数。
        List<String> peers = actions.livePeers();
        boolean accepted = actions.isStarted() && actions.triggerDigestCheck(serviceKey);
        int affectedPeers = 0;
        if (accepted && peers != null) {
            for (String peer : peers) {
                if (peer == null || peer.isEmpty() || localNodeId.equals(peer)) {
                    continue;
                }
                // 与 ClusterRuntime 周期摘要任务保持一致：仅 nodeId 字典序较小方发起。
                if (localNodeId.compareTo(peer) < 0) {
                    affectedPeers++;
                }
            }
        }
        String message;
        if (!accepted) {
            message = "cluster sync runtime is not started";
        } else if (affectedPeers == 0) {
            message = "digest check accepted; no eligible peers to initiate";
        } else {
            message = "digest check scheduled for " + affectedPeers + " peer(s)";
        }
        return new SyncActionResult(ACTION_DIGEST_CHECK, service, accepted, affectedPeers, message);
    }

    /**
     * 触发指定服务的整源快照对齐。
     *
     * @param service 目标服务，不能为空
     * @return 动作受理结果
     */
    @Override
    public SyncActionResult triggerSnapshotSync(ServiceId service) {
        Objects.requireNonNull(service, "service");
        ServiceKey serviceKey = AdminSnapshotSupport.toServiceKey(service);
        boolean started = actions.isStarted();
        int scheduled = started ? actions.requestSnapshotSync(serviceKey) : 0;
        // 集群运行中即视为动作已受理；没有存活对端时受理成功但影响对端数为 0。
        boolean accepted = started;
        String message;
        if (!accepted) {
            message = "cluster sync runtime is not started";
        } else if (scheduled <= 0) {
            message = "snapshot sync accepted; no live peers";
        } else {
            message = "snapshot sync scheduled for " + scheduled + " peer(s)";
        }
        return new SyncActionResult(ACTION_SNAPSHOT_SYNC, service, accepted, Math.max(0, scheduled), message);
    }
}
