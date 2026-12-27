package com.meepio.middleware.weaver.server.cp;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.config.CpRaftOptions;
import com.meepio.middleware.weaver.cp.raft.node.JraftCpRaftNode;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpStateMachine;
import com.meepio.middleware.weaver.cp.service.DefaultCpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;

import java.nio.file.Paths;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 服务端 CP 控制面运行时：创建并管理 JRaft 节点、投影缓存与 CP 控制服务。
 *
 * <p>装配关系：</p>
 * <pre>
 * ServerOptions(CP 开关 / dataDir / groupId / peerId / peers)
 *      └─ CpRaftOptions（叠加 RegistryConfig 的 LeaseRead / ReadIndex 开关）
 *           └─ JraftCpRaftNode（确定性 CP 状态机 + CpProjectionCache）
 *                ├─ DefaultCpControlService（写/读/服务目录，供 gRPC 控制面调用）
 *                └─ CpProjectionCache（同时注入 PushDispatcher，驱动 AP+CP 合并视图推送）
 * </pre>
 *
 * <p>生命周期：构造只创建对象不启动 Raft；{@link #start()} 幂等启动 Raft 节点（选主在后台完成，
 * 控制面读写调用在未选出 Leader 时按 Raft 语义返回可重试错误）；{@link #stop()} 幂等关闭节点。
 * 服务端启动失败回滚时必须调用 {@link #stop()} 避免 Raft 线程/端口泄漏。</p>
 */
public final class CpRuntime implements AutoCloseable {
    /** CP Raft 节点（管理日志/选主/提案/读索引）。 */
    private final JraftCpRaftNode raftNode;
    /** CP 控制面服务门面（gRPC CpWrite/CpRead/ListServices 的业务入口）。 */
    private final CpControlService controlService;
    /** CP 投影缓存（Raft apply 线程更新，推送/查询线程无锁读取不可变视图）。 */
    private final CpProjectionCache projectionCache;
    /** CP 侧指标注册表（状态机/幂等表/Raft 指标），管理面只读快照数据源。 */
    private final MetricsRegistry metrics;
    /** 启动幂等开关。 */
    private final AtomicBoolean started = new AtomicBoolean(false);
    /** 停止幂等开关：关闭后禁止再次启动。 */
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    /**
     * 根据服务端启动选项装配 CP 运行时（不启动 Raft）。
     *
     * @param engine  本地 AP 状态机门面，用于构建 AP 服务目录数据源，不能为空
     * @param options 服务端启动选项（须已启用 CP 且配置完整），不能为空
     * @param clock   注入时钟（Leader 侧链路用于写入 proposedAtMs），不能为空
     */
    public CpRuntime(ApEngine engine, ServerOptions options, Clock clock) {
        this(engine, options, clock, new MetricsRegistry());
    }

    /**
     * 使用节点级共享指标注册表装配 CP 运行时（不启动 Raft）。
     *
     * <p>管理面指标接口与探测/其它节点组件共享同一 {@link MetricsRegistry} 快照，
     * 避免 CP 指标与节点指标分散在多个注册表导致管理面只能看到 CP 子集。</p>
     *
     * @param engine  本地 AP 状态机门面，不能为空
     * @param options 服务端启动选项（须已启用 CP 且配置完整），不能为空
     * @param clock   注入时钟，不能为空
     * @param metrics 节点级共享指标注册表，不能为空
     */
    public CpRuntime(ApEngine engine, ServerOptions options, Clock clock, MetricsRegistry metrics) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(metrics, "metrics");
        if (!options.cpEnabled()) {
            throw new IllegalArgumentException("CP is not enabled in server options");
        }
        CpRaftOptions raftOptions = CpRaftOptions.from(options.config(), options.cpPeerId(),
                options.cpPeers(), Paths.get(options.cpDataDir()))
                .groupId(options.cpGroupId())
                .build();
        this.metrics = metrics;
        this.projectionCache = new CpProjectionCache();
        // 状态机与 Raft 节点共用同一投影缓存：apply 顺序为 状态机 -> 投影缓存 -> appliedIndex。
        this.raftNode = new JraftCpRaftNode(raftOptions,
                new CpStateMachine(IdempotencyPolicy.from(options.config()), metrics),
                projectionCache, metrics);
        this.controlService = new DefaultCpControlService(raftNode, options.config(), clock,
                new ApServiceCatalogSource(engine));
    }

    /**
     * 启动 CP Raft 节点。幂等；启动失败时回滚启动标记并抛出原异常，允许调用方统一回滚。
     */
    public void start() {
        if (stopped.get()) {
            throw new IllegalStateException("CP runtime already stopped");
        }
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            raftNode.start();
        } catch (RuntimeException e) {
            started.set(false);
            throw e;
        }
    }

    /**
     * 关闭 CP Raft 节点。幂等；未启动或已关闭时无效果。
     */
    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        if (started.compareAndSet(true, false)) {
            raftNode.shutdown();
        }
    }

    /** {@inheritDoc} 等价于 {@link #stop()}。 */
    @Override
    public void close() {
        stop();
    }

    /** @return CP 控制面服务门面 */
    public CpControlService controlService() {
        return controlService;
    }

    /** @return CP 投影缓存（与 JraftCpRaftNode 内部为同一实例） */
    public CpProjectionCache projectionCache() {
        return projectionCache;
    }

    /** @return 底层 CP Raft 节点（诊断与测试用途） */
    public JraftCpRaftNode raftNode() {
        return raftNode;
    }

    /** @return CP 指标注册表（管理面只读快照数据源） */
    public MetricsRegistry metrics() {
        return metrics;
    }
}
