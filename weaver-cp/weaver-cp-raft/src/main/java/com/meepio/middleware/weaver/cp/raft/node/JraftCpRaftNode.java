package com.meepio.middleware.weaver.cp.raft.node;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.closure.ReadIndexClosure;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.Task;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.ReadOnlyOption;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.config.CpRaftOptions;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpApplyCompletion;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpRaftStateMachine;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpStateMachine;
import com.meepio.middleware.weaver.cp.raft.storage.WeaverJRaftServiceFactory;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.cp.view.read.CpReadConsistencyPolicy;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 基于 JRaft 1.3.x 的 {@link CpRaftNode} 默认实现。
 *
 * <p>职责：</p>
 * <ol>
 *   <li>按 {@link CpRaftOptions} 组装 JRaft {@link NodeOptions} 与初始成员配置，管理节点启停；</li>
 *   <li>封装同步提案：编码 {@link CpCommand} 为确定性字节，提交 {@link Task}，等待状态机回填
 *       {@link CpApplyResult}，把 JRaft 失败状态统一映射为权威 {@link ErrorCode}；</li>
 *   <li>封装一致性读：默认 ReadIndex；LeaseRead 仅在显式开关开启时生效，且 JRaft 内部会在租约失效时
 *       自动降级为 ReadOnlySafe；{@code LOCAL_CACHE_READ} 直接读本地 appliedIndex；</li>
 *   <li>管理本地状态机适配层 {@link CpRaftStateMachine} 与投影缓存生命周期。</li>
 * </ol>
 *
 * <p>关键语义：</p>
 * <ul>
 *   <li>提案在非 Leader 上立即抛出 {@code NOT_LEADER}/{@code LEADER_UNKNOWN}，不做静默本地提交；</li>
 *   <li>等待提案超时后，提案可能仍在后台被提交并最终 apply（Raft 语义）；调用方需依赖幂等键安全重试；</li>
 *   <li>ReadIndex 返回前保证本地 apply 已追平读索引，避免读到落后视图；</li>
 *   <li>所有超时等待使用 {@code System.nanoTime()} 计算剩余时间，不使用墙钟时间做业务判断。</li>
 * </ul>
 *
 * <p>线程安全：启动/关闭串行；提案与读取支持多线程并发调用。</p>
 */
public final class JraftCpRaftNode implements CpRaftNode {
    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(JraftCpRaftNode.class);
    /** 存储子目录名：Raft 日志。 */
    private static final String LOG_DIR = "log";
    /** 存储子目录名：Raft 元数据。 */
    private static final String META_DIR = "meta";
    /** 存储子目录名：快照。 */
    private static final String SNAPSHOT_DIR = "snapshot";

    /** 节点配置。 */
    private final CpRaftOptions options;
    /** JRaft 状态机适配层。 */
    private final CpRaftStateMachine stateMachine;
    /** 指标注册表。 */
    private final MetricsRegistry metrics;
    /** 本节点 Raft 地址。 */
    private final PeerId selfPeerId;
    /** 初始成员配置。 */
    private final Configuration initialConfiguration;
    /** JRaft 组服务，持有 Node 与 RPC Server。 */
    private RaftGroupService raftGroupService;
    /** JRaft 节点实例；start 后非空。 */
    private volatile Node node;
    /** 是否已完成启动。 */
    private volatile boolean started;
    /** 是否已关闭（保证 shutdown 幂等且禁止重复启动）。 */
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    /**
     * 构造节点（不启动）。
     *
     * @param options         Raft 节点配置，不能为空
     * @param stateMachine    确定性 CP 状态机，不能为空
     * @param projectionCache CP 投影缓存，不能为空
     * @param metrics         指标注册表，不能为空
     */
    public JraftCpRaftNode(CpRaftOptions options, CpStateMachine stateMachine,
                           CpProjectionCache projectionCache, MetricsRegistry metrics) {
        this.options = Objects.requireNonNull(options, "options");
        Objects.requireNonNull(stateMachine, "stateMachine");
        Objects.requireNonNull(projectionCache, "projectionCache");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.selfPeerId = parsePeer(options.selfPeerId());
        this.initialConfiguration = parseConfiguration(options.initialPeers());
        this.stateMachine = new CpRaftStateMachine(stateMachine, projectionCache, metrics);
    }

    /**
     * 便捷工厂：创建状态机/投影缓存并启动节点。
     *
     * @param options           Raft 节点配置，不能为空
     * @param idempotencyPolicy CP 幂等策略，不能为空
     * @param metrics           指标注册表，不能为空
     * @return 已启动的节点
     */
    public static JraftCpRaftNode createAndStart(CpRaftOptions options, IdempotencyPolicy idempotencyPolicy,
                                                 MetricsRegistry metrics) {
        Objects.requireNonNull(idempotencyPolicy, "idempotencyPolicy");
        CpStateMachine cpStateMachine = new CpStateMachine(idempotencyPolicy, metrics);
        JraftCpRaftNode cpNode = new JraftCpRaftNode(options, cpStateMachine, new CpProjectionCache(), metrics);
        cpNode.start();
        return cpNode;
    }

    /**
     * 启动 JRaft 节点（幂等）。
     *
     * <p>流程：准备 log/meta/snapshot 子目录 -> 组装 NodeOptions -> 创建 RaftGroupService ->
     * 启动节点。启动失败统一抛出 {@code UNAVAILABLE}，并尽量回收已创建的组服务资源。</p>
     */
    @Override
    public synchronized void start() {
        if (shutdown.get()) {
            throw new RegistryException(ErrorCode.UNAVAILABLE, "CP raft node already shut down");
        }
        if (started) {
            return;
        }
        final Path dataDir = options.dataDir().toAbsolutePath();
        final Path logDir = dataDir.resolve(LOG_DIR);
        final Path metaDir = dataDir.resolve(META_DIR);
        final Path snapshotDir = dataDir.resolve(SNAPSHOT_DIR);
        try {
            Files.createDirectories(logDir);
            Files.createDirectories(metaDir);
            Files.createDirectories(snapshotDir);
        } catch (Exception e) {
            throw new RegistryException(ErrorCode.UNAVAILABLE,
                    "failed to prepare CP raft data directories: " + e.getMessage());
        }
        NodeOptions nodeOptions = new NodeOptions();
        nodeOptions.setFsm(stateMachine);
        nodeOptions.setElectionTimeoutMs(options.electionTimeoutMs());
        nodeOptions.setSnapshotIntervalSecs(options.snapshotIntervalSecs());
        nodeOptions.setLogUri(logDir.toString());
        nodeOptions.setRaftMetaUri(metaDir.toString());
        nodeOptions.setSnapshotUri(snapshotDir.toString());
        nodeOptions.setInitialConf(initialConfiguration);
        // 使用纯 Java 文件日志存储替换 JRaft 默认的 RocksDB 日志存储，避免引入本地 JNI 依赖。
        nodeOptions.setServiceFactory(new WeaverJRaftServiceFactory());
        // 关闭 JRaft 自带 CLI RPC 服务，避免额外端口占用与暴露面。
        nodeOptions.setDisableCli(true);
        nodeOptions.setEnableMetrics(false);

        RaftGroupService service = null;
        try {
            service = new RaftGroupService(options.groupId(), selfPeerId, nodeOptions);
            Node startedNode = service.start();
            if (startedNode == null) {
                throw new IllegalStateException("RaftGroupService.start returned null node");
            }
            this.raftGroupService = service;
            this.node = startedNode;
            this.started = true;
            LOGGER.info("CP raft node started: groupId={} selfPeerId={} initialPeers={} dataDir={}",
                    options.groupId(), options.selfPeerId(), options.initialPeers(), dataDir);
        } catch (RuntimeException e) {
            // 启动半途失败时尽量关闭已创建的服务，避免端口与线程泄漏。
            if (service != null) {
                try {
                    service.shutdown();
                } catch (RuntimeException shutdownError) {
                    LOGGER.warn("failed to clean up half-started CP raft service", shutdownError);
                }
            }
            if (e instanceof RegistryException) {
                throw (RegistryException) e;
            }
            throw new RegistryException(ErrorCode.UNAVAILABLE,
                    "failed to start CP raft node: " + e.getMessage());
        }
    }

    @Override
    public boolean isStarted() {
        return started && !shutdown.get();
    }

    @Override
    public boolean isLeader() {
        Node current = node;
        return current != null && current.isLeader();
    }

    @Override
    public String leaderId() {
        Node current = node;
        if (current == null) {
            return null;
        }
        PeerId leader = current.getLeaderId();
        return leader == null || leader.isEmpty() ? null : leader.toString();
    }

    @Override
    public CpApplyResult propose(CpCommand command) {
        return propose(command, options.proposeTimeoutMs());
    }

    /**
     * 提交 CP 命令并同步等待 apply 结果。
     *
     * <p>流程：检查启动状态与 Leader 身份 -> 编码命令 -> 构造 Task 与自定义闭包 ->
     * 提交给 JRaft -> 等待 FSM 回填业务结果 -> 检查 JRaft 状态 -> 返回业务结果。</p>
     */
    @Override
    public CpApplyResult propose(CpCommand command, long timeoutMs) {
        requireStarted();
        Objects.requireNonNull(command, "command");
        long effectiveTimeout = requirePositiveTimeout(timeoutMs);
        Node current = node;
        if (!current.isLeader()) {
            throw notLeaderError(current);
        }
        final byte[] encoded;
        try {
            encoded = CpCommandCodec.encode(command);
        } catch (IllegalArgumentException e) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "failed to encode CP command: " + e.getMessage());
        }
        CpProposalClosure closure = new CpProposalClosure();
        Task task = new Task(ByteBuffer.wrap(encoded), closure);
        try {
            current.apply(task);
        } catch (RuntimeException e) {
            throw new RegistryException(ErrorCode.UNAVAILABLE,
                    "failed to submit CP proposal: " + e.getMessage());
        }
        try {
            if (!closure.await(effectiveTimeout)) {
                throw new RegistryException(ErrorCode.TIMEOUT,
                        "CP proposal timed out after " + effectiveTimeout + " ms");
            }
        } catch (InterruptedException e) {
            // 等待被中断：恢复中断标记并返回可重试错误，由调用方决定是否重试。
            Thread.currentThread().interrupt();
            throw new RegistryException(ErrorCode.UNAVAILABLE, "interrupted while waiting for CP proposal");
        }
        Status status = closure.status();
        if (status != null && !status.isOk()) {
            throw mapRaftStatus(status, "CP proposal");
        }
        CpApplyResult result = closure.applyResult();
        if (result == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP proposal completed without apply result");
        }
        return result;
    }

    @Override
    public long readIndex(ConsistencyLevel level) {
        return readIndex(level, options.readIndexTimeoutMs());
    }

    /**
     * 执行一致性读。
     *
     * <p>规则：</p>
     * <ul>
     *   <li>{@code LOCAL_CACHE_READ}：显式允许读本地缓存，直接返回当前 appliedIndex，不触发共识；</li>
     *   <li>{@code READ_INDEX}（默认）：向 JRaft 获取 ReadIndex（ReadOnlySafe），等待本地 apply 追平；</li>
     *   <li>{@code LEASE_READ}：仅当 {@code leaseReadEnabled=true} 时使用 ReadOnlyLeaseBased；
     *       否则按策略降级为 ReadIndex；即使启用，JRaft 在租约无效时也会自动降级为 ReadOnlySafe。</li>
     * </ul>
     */
    @Override
    public long readIndex(ConsistencyLevel level, long timeoutMs) {
        requireStarted();
        long effectiveTimeout = requirePositiveTimeout(timeoutMs);
        ConsistencyLevel requested = CpReadConsistencyPolicy.requestedOrDefault(level);
        if (requested == ConsistencyLevel.LOCAL_CACHE_READ) {
            // 显式本地缓存读：不要求 Leader，直接返回当前本地已应用索引。
            metrics.increment(MetricNames.CP_READ_TOTAL);
            return stateMachine.lastAppliedIndex();
        }
        // 这里传入 leaseValid=true 只表示“开关已打开时按租约读提交给 JRaft”，
        // 真正的租约有效性由 JRaft NodeImpl 校验，失效时自动降级 ReadOnlySafe。
        ConsistencyLevel effective = CpReadConsistencyPolicy.effective(requested,
                options.leaseReadEnabled(), options.leaseReadEnabled());
        if (effective == ConsistencyLevel.LOCAL_CACHE_READ) {
            metrics.increment(MetricNames.CP_READ_TOTAL);
            return stateMachine.lastAppliedIndex();
        }
        Node current = node;
        if (!current.isLeader()) {
            throw notLeaderError(current);
        }
        ReadOnlyOption option = effective == ConsistencyLevel.LEASE_READ
                ? ReadOnlyOption.ReadOnlyLeaseBased : ReadOnlyOption.ReadOnlySafe;
        final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(effectiveTimeout);
        final CountDownLatch latch = new CountDownLatch(1);
        final Status[] statusHolder = new Status[1];
        final long[] indexHolder = new long[] {ReadIndexClosure.INVALID_LOG_INDEX};
        ReadIndexClosure closure = new ReadIndexClosure() {
            @Override
            public void run(Status status, long index, byte[] reqCtx) {
                // 保存回调结果并唤醒等待线程；回调可能在 JRaft 线程执行，只做最小赋值。
                statusHolder[0] = status;
                indexHolder[0] = index;
                latch.countDown();
            }
        };
        try {
            current.readIndex(option, new byte[0], closure);
        } catch (RuntimeException e) {
            throw new RegistryException(ErrorCode.UNAVAILABLE,
                    "failed to submit CP readIndex: " + e.getMessage());
        }
        try {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L || !latch.await(remainingNanos, TimeUnit.NANOSECONDS)) {
                throw new RegistryException(ErrorCode.TIMEOUT,
                        "CP readIndex timed out after " + effectiveTimeout + " ms");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RegistryException(ErrorCode.UNAVAILABLE, "interrupted while waiting for CP readIndex");
        }
        Status status = statusHolder[0];
        if (status != null && !status.isOk()) {
            throw mapRaftStatus(status, "CP readIndex");
        }
        long readIndex = indexHolder[0] >= 0L ? indexHolder[0] : closure.getIndex();
        if (readIndex < 0L) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP readIndex returned invalid index");
        }
        // 等待本地状态机 apply 追平 readIndex，保证后续本地投影读取满足线性一致。
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
            throw new RegistryException(ErrorCode.TIMEOUT,
                    "CP readIndex apply wait timed out after " + effectiveTimeout + " ms");
        }
        long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
        if (!stateMachine.awaitApplied(readIndex, remainingMs)) {
            throw new RegistryException(ErrorCode.TIMEOUT,
                    "CP local apply did not catch up readIndex " + readIndex + " in time");
        }
        metrics.increment(MetricNames.CP_READ_TOTAL);
        return readIndex;
    }

    @Override
    public boolean awaitApplied(long targetIndex, long timeoutMs) {
        return stateMachine.awaitApplied(targetIndex, timeoutMs);
    }

    @Override
    public long appliedIndex() {
        return stateMachine.lastAppliedIndex();
    }

    @Override
    public CpRaftStateMachine stateMachine() {
        return stateMachine;
    }

    @Override
    public CpProjectionCache projectionCache() {
        return stateMachine.projectionCache();
    }

    @Override
    public void triggerSnapshot() {
        requireStarted();
        Node current = node;
        if (!current.isLeader()) {
            LOGGER.info("skip CP snapshot trigger because local node is not leader");
            return;
        }
        try {
            current.snapshot(new Closure() {
                @Override
                public void run(Status status) {
                    LOGGER.info("CP snapshot trigger completed: {}", status);
                }
            });
        } catch (RuntimeException e) {
            // 手动触发快照属于运维辅助能力，失败只记录日志，不影响主链路。
            LOGGER.warn("failed to trigger CP snapshot", e);
        }
    }

    @Override
    public synchronized void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            return;
        }
        Node current = node;
        RaftGroupService service = raftGroupService;
        try {
            if (service != null) {
                service.shutdown();
            } else if (current != null) {
                current.shutdown();
            }
        } catch (RuntimeException e) {
            LOGGER.warn("error while shutting down CP raft service", e);
        }
        if (current != null) {
            try {
                current.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        // 显式关闭状态机适配层执行器；onShutdown 内部幂等，可安全重复调用。
        stateMachine.onShutdown();
        started = false;
        LOGGER.info("CP raft node shut down: selfPeerId={}", options.selfPeerId());
    }

    /** 校验节点已启动且未关闭。 */
    private void requireStarted() {
        if (!isStarted()) {
            throw new RegistryException(ErrorCode.UNAVAILABLE, "CP raft node is not started");
        }
    }

    /** 校验超时为正数。 */
    private static long requirePositiveTimeout(long timeoutMs) {
        if (timeoutMs <= 0L) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "timeoutMs must be positive: " + timeoutMs);
        }
        return timeoutMs;
    }

    /** 构造非 Leader 错误：Leader 已知返回 NOT_LEADER，未知返回 LEADER_UNKNOWN。 */
    private RegistryException notLeaderError(Node current) {
        PeerId leader = current.getLeaderId();
        if (leader == null || leader.isEmpty()) {
            return new RegistryException(ErrorCode.LEADER_UNKNOWN, "CP raft leader is unknown");
        }
        return new RegistryException(ErrorCode.NOT_LEADER,
                "not CP raft leader, current leader=" + leader);
    }

    /**
     * 把 JRaft 状态错误映射为权威错误码（设计 §20.3 唯一映射原则）。
     *
     * @param status JRaft 非 OK 状态
     * @param action 操作描述，便于日志与错误信息定位
     * @return 携带权威错误码的异常
     */
    private static RegistryException mapRaftStatus(Status status, String action) {
        RaftError raftError = status.getRaftError();
        String message = action + " failed: " + status.getErrorMsg();
        if (raftError == null) {
            return new RegistryException(ErrorCode.UNAVAILABLE, message);
        }
        switch (raftError) {
            case ELEADERREMOVED:
            case ENEWLEADER:
            case ELEADERCONFLICT:
                return new RegistryException(ErrorCode.NOT_LEADER, message);
            case ETIMEDOUT:
            case ERAFTTIMEDOUT:
                return new RegistryException(ErrorCode.TIMEOUT, message);
            case ENODESHUTDOWN:
            case ESHUTDOWN:
            case ESTOP:
            case EBUSY:
            case EAGAIN:
                return new RegistryException(ErrorCode.UNAVAILABLE, message);
            case EINVAL:
            case EREQUEST:
                return new RegistryException(ErrorCode.INVALID_ARGUMENT, message);
            case ESTATEMACHINE:
            case EINTERNAL:
                return new RegistryException(ErrorCode.INTERNAL, message);
            default:
                return new RegistryException(ErrorCode.UNAVAILABLE, message);
        }
    }

    /** 解析单个 peerId 字符串（host:port:idx 形式），失败转换为参数非法。 */
    private static PeerId parsePeer(String raw) {
        try {
            PeerId peerId = PeerId.parsePeer(raw);
            if (peerId == null || peerId.isEmpty()) {
                throw new IllegalArgumentException("empty peerId");
            }
            return peerId;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("invalid CP raft peerId: " + raw, e);
        }
    }

    /** 解析初始成员列表为 JRaft Configuration。 */
    private static Configuration parseConfiguration(List<String> peers) {
        Configuration configuration = new Configuration();
        for (String raw : peers) {
            configuration.addPeer(parsePeer(raw));
        }
        return configuration;
    }

    /**
     * 提案完成闭包：同时承担 JRaft 完成通知与业务结果回填。
     *
     * <p>状态机在调用 {@code run(Status)} 之前通过 {@link CpApplyCompletion#complete} 回填业务结果；
     * 若提案在提交阶段即失败（如失去 Leader），JRaft 直接以非 OK 状态调用 {@code run}，
     * 此时业务结果为空，由 {@link #propose(CpCommand, long)} 根据 Status 映射错误。</p>
     */
    private static final class CpProposalClosure implements Closure, CpApplyCompletion {
        /** 等待提案完成的倒计时门闩。 */
        private final CountDownLatch latch = new CountDownLatch(1);
        /** JRaft 完成状态（volatile 保证等待线程可见）。 */
        private volatile Status status;
        /** 状态机回填的业务结果（volatile 保证等待线程可见）。 */
        private volatile CpApplyResult applyResult;

        @Override
        public void complete(CpApplyResult result) {
            this.applyResult = result;
        }

        @Override
        public void run(Status s) {
            this.status = s;
            latch.countDown();
        }

        /**
         * 等待提案完成。
         *
         * @param timeoutMs 超时（毫秒）
         * @return true 表示在超时内完成；false 表示超时
         * @throws InterruptedException 等待被中断
         */
        boolean await(long timeoutMs) throws InterruptedException {
            return latch.await(timeoutMs, TimeUnit.MILLISECONDS);
        }

        /** @return JRaft 完成状态；未完成时为 null */
        Status status() {
            return status;
        }

        /** @return 状态机回填的业务结果；未回填时为 null */
        CpApplyResult applyResult() {
            return applyResult;
        }
    }
}
