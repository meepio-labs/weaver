package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.StateMachineAdapter;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.error.RaftException;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpStateSnapshotCodec;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * JRaft 状态机适配层：把 JRaft 日志 apply、快照保存/加载与 Weaver 确定性 CP 状态机、投影缓存桥接起来。
 *
 * <p>职责边界（对齐设计 §9.4、§12.3）：</p>
 * <ul>
 *   <li><b>apply 串行化</b>：JRaft 在单个 FSM 线程按日志索引顺序调用 {@link #onApply(Iterator)}，
 *       本类再叠加一把显式锁，保证 apply、快照捕获、快照恢复三者之间的可见性与原子性；</li>
 *   <li><b>确定性跳损</b>：日志字节无法解码为 {@link CpCommand} 时，所有副本观察到同一份坏字节，
 *       因此统一执行“推进 appliedIndex + 当前水位 GC”的空推进，绝不让某个副本因解码失败而分叉；</li>
 *   <li><b>快照原子捕获</b>：{@link #onSnapshotSave} 在 FSM 线程持锁捕获不可变 {@link CpStateSnapshot}，
 *       保证快照内容的 {@code appliedIndex} 与 JRaft 快照元数据严格一致；磁盘写入放到独立单线程执行器，
 *       不阻塞 FSM apply 线程；</li>
 *   <li><b>快照恢复</b>：{@link #onSnapshotLoad} 解码后一次性恢复状态机与投影缓存，恢复失败直接返回
 *       false，由 JRaft 拒绝安装该快照，绝不部分加载；</li>
 *   <li><b>读索引等待</b>：{@link #awaitApplied(long, long)} 提供条件变量等待本地 apply 追平 ReadIndex，
 *       供上层 CP 一致性读使用。</li>
 * </ul>
 *
 * <p>线程安全：所有状态变更都在 {@link #stateLock} 保护下执行；{@link #lastAppliedIndex} 与
 * {@link #leader} 为 volatile，供读路径无锁观察。</p>
 */
public final class CpRaftStateMachine extends StateMachineAdapter {
    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(CpRaftStateMachine.class);
    /** 快照数据文件名（与 JRaft snapshot 元数据同目录，通过 {@code SnapshotWriter.addFile} 登记）。 */
    public static final String SNAPSHOT_FILE = "cp-state.bin";

    /** Weaver 确定性 CP 状态机，负责业务状态迁移与幂等表。 */
    private final CpStateMachine stateMachine;
    /** CP 投影缓存，负责把 apply 结果投影为按服务隔离的只读视图。 */
    private final CpProjectionCache projectionCache;
    /** 指标注册表（当前用于透传/扩展 CP 指标，保留引用避免后续重复构造）。 */
    private final MetricsRegistry metrics;

    /** 保护 apply、快照捕获与快照恢复的互斥锁。 */
    private final ReentrantLock stateLock = new ReentrantLock();
    /** apply 进度条件变量：每次 lastAppliedIndex 推进后 signalAll，供 ReadIndex 等待。 */
    private final Condition appliedCondition = stateLock.newCondition();
    /** 最近一次已 apply 的 Raft 日志索引（volatile 便于无锁读取）。 */
    private volatile long lastAppliedIndex;
    /** 当前节点是否为 Leader（由 JRaft 回调更新）。 */
    private volatile boolean leader;
    /** 是否已关闭（保证 onShutdown 幂等）。 */
    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    /** 快照落盘单线程执行器：守护线程，避免阻塞 JVM 退出。 */
    private final ExecutorService snapshotExecutor =
            Executors.newSingleThreadExecutor(new NamedThreadFactory("weaver-cp-raft-snapshot", true));

    /**
     * 构造 JRaft 状态机适配层。
     *
     * @param stateMachine    确定性 CP 状态机，不能为空
     * @param projectionCache CP 投影缓存，不能为空
     * @param metrics         指标注册表，不能为空
     */
    public CpRaftStateMachine(CpStateMachine stateMachine, CpProjectionCache projectionCache,
                              MetricsRegistry metrics) {
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.projectionCache = Objects.requireNonNull(projectionCache, "projectionCache");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        // 初始进度以状态机当前 appliedIndex 为准（冷启动为 0；测试中可能预置状态）。
        this.lastAppliedIndex = stateMachine.appliedIndex();
    }

    /**
     * JRaft apply 回调：顺序处理一批已提交日志条目。
     *
     * <p>处理流程（每个数据条目）：</p>
     * <ol>
     *   <li>读取当前条目的索引与数据，先保存当前条目的 {@code done} 闭包；</li>
     *   <li>持锁解码命令并调用 {@link CpStateMachine#apply(long, CpCommand)}；</li>
     *   <li>用 apply 后的不可变状态快照驱动 {@link CpProjectionCache#apply}，只重建受影响服务；</li>
     *   <li>推进 {@link #lastAppliedIndex} 并唤醒等待 ReadIndex 的线程；</li>
     *   <li>解锁后把业务结果回填给实现了 {@link CpApplyCompletion} 的闭包，再调用
     *       {@code done.run(Status.OK())} 完成提案；</li>
     *   <li>调用 {@code iter.next()} 前进到下一条日志，保证 onApply 返回时迭代器已耗尽。</li>
     * </ol>
     *
     * <p>注意：必须使用 {@code iter.getData()} 读取数据、最后调用 {@code iter.next()} 前进；
     * JRaft 的 {@code Iterator} 在 {@code next()} 时即推进当前索引，若先用 {@code next()} 再取
     * {@code done()} 会错位到下一个条目。</p>
     *
     * @param iter JRaft 日志迭代器，不能为空
     */
    @Override
    public void onApply(final Iterator iter) {
        while (iter.hasNext()) {
            final long index = iter.getIndex();
            final long term = iter.getTerm();
            final ByteBuffer data = iter.getData();
            final Closure done = iter.done();
            CpApplyResult applyResult;
            stateLock.lock();
            try {
                applyResult = applyLocked(index, term, data);
                lastAppliedIndex = index;
                // apply 进度推进后唤醒所有等待 ReadIndex 追平的读者。
                appliedCondition.signalAll();
            } finally {
                stateLock.unlock();
            }
            // 闭包回调放到锁外：避免等待方立即执行回调逻辑时反向拖住 FSM 锁。
            if (done != null) {
                if (done instanceof CpApplyCompletion) {
                    ((CpApplyCompletion) done).complete(applyResult);
                }
                // 业务错误已编码在 CpApplyResult 中，JRaft 层面始终视为成功 apply，
                // 防止单个业务失败被 JRaft 误判为状态机错误而阻断整个副本。
                done.run(Status.OK());
            }
            // 前进到下一条日志；onApply 返回前必须耗尽迭代器，否则 JRaft 会记录错误并重置应用状态。
            iter.next();
        }
    }

    /**
     * 在已持有 {@link #stateLock} 的前提下处理单个日志条目。
     *
     * @param index 日志索引
     * @param term  日志任期（仅用于日志定位）
     * @param data  日志数据缓冲区，可为 null/空（按损坏条目处理）
     * @return 本次 apply 结果（不会为 null）
     */
    private CpApplyResult applyLocked(long index, long term, ByteBuffer data) {
        byte[] bytes = toBytes(data);
        final CpCommand command;
        try {
            // 解码失败属于确定性损坏：同一份坏字节在所有副本都会失败，因此统一走空推进路径。
            command = CpCommandCodec.decode(bytes);
        } catch (IllegalArgumentException e) {
            LOGGER.error("corrupted CP command at index={} term={}, advance deterministically: {}",
                    index, term, e.getMessage());
            stateMachine.advanceWithoutCommand(index);
            // 投影视图也要推进 appliedIndex，但无服务受影响、不通知监听器。
            projectionCache.apply(index, Collections.<CpServiceKey>emptySet(),
                    stateMachine.snapshot());
            return CpApplyResult.of(CpWriteResult.failure(ErrorCode.INTERNAL,
                    "corrupted CP command at index " + index),
                    Collections.<CpServiceKey>emptySet(), false);
        }
        CpApplyResult result = stateMachine.apply(index, command);
        // 先取状态机快照再更新投影：保证投影重建读取到的是本条命令 apply 后的完整状态。
        CpStateSnapshot snapshot = stateMachine.snapshot();
        projectionCache.apply(index, result.affectedServices(), snapshot);
        return result;
    }

    /** 把只读 ByteBuffer 转为字节数组；不改变原缓冲区 position/limit。 */
    private static byte[] toBytes(ByteBuffer data) {
        if (data == null) {
            return new byte[0];
        }
        ByteBuffer view = data.duplicate();
        byte[] bytes = new byte[view.remaining()];
        view.get(bytes);
        return bytes;
    }

    /**
     * JRaft 快照保存回调。
     *
     * <p>流程：在 FSM 线程持锁捕获不可变状态快照（保证与 JRaft 记录的 lastAppliedIndex 一致），
     * 然后将“确定性编码 + 写文件 + fsync + addFile”提交到单线程执行器异步完成，
     * 最终通过 {@code done.run(...)} 通知 JRaft 成功或失败。快照写盘失败必须显式返回非 OK 状态，
     * 禁止吞掉错误导致 JRaft 误以为快照已落盘。</p>
     *
     * @param writer JRaft 快照写入器
     * @param done   快照完成闭包，必须且只能调用一次
     */
    @Override
    public void onSnapshotSave(final SnapshotWriter writer, final Closure done) {
        Objects.requireNonNull(writer, "writer");
        Objects.requireNonNull(done, "done");
        final CpStateSnapshot snapshot;
        stateLock.lock();
        try {
            // 在 FSM 锁内捕获快照，确保快照 appliedIndex 与 JRaft 快照元数据严格一致。
            snapshot = stateMachine.snapshot();
        } finally {
            stateLock.unlock();
        }
        try {
            snapshotExecutor.execute(() -> writeSnapshot(writer, done, snapshot));
        } catch (RejectedExecutionException e) {
            // 执行器已关闭（节点正在 shutdown），明确告知 JRaft 快照失败。
            done.run(new Status(RaftError.ESHUTDOWN, "CP snapshot executor is shut down"));
        }
    }

    /** 异步写快照文件并回调 JRaft；任何异常都转换为非 OK 状态。 */
    private void writeSnapshot(SnapshotWriter writer, Closure done, CpStateSnapshot snapshot) {
        try {
            byte[] bytes = CpStateSnapshotCodec.encode(snapshot);
            Path directory = Paths.get(writer.getPath());
            Files.createDirectories(directory);
            Path file = directory.resolve(SNAPSHOT_FILE);
            // 使用 FileOutputStream + FD.sync 保证元数据落盘后再向 JRaft 登记文件，避免宕机丢快照。
            try (FileOutputStream out = new FileOutputStream(file.toFile())) {
                out.write(bytes);
                out.getFD().sync();
            }
            if (!writer.addFile(SNAPSHOT_FILE)) {
                done.run(new Status(RaftError.EIO, "failed to register CP snapshot file: %s", SNAPSHOT_FILE));
                return;
            }
            LOGGER.info("CP snapshot saved: appliedIndex={} bytes={}", snapshot.appliedIndex(), bytes.length);
            done.run(Status.OK());
        } catch (Exception e) {
            LOGGER.error("failed to save CP snapshot at appliedIndex={}", snapshot.appliedIndex(), e);
            done.run(new Status(RaftError.EIO, "failed to save CP snapshot: %s", e.getMessage()));
        }
    }

    /**
     * JRaft 快照加载回调。
     *
     * <p>读取并解码 {@link #SNAPSHOT_FILE}，在锁内一次性恢复状态机与投影缓存；任何读取、解码或
     * 索引校验失败都返回 false，由 JRaft 拒绝安装快照并走后续拉取流程，禁止部分加载。</p>
     *
     * @param reader JRaft 快照读取器
     * @return true 表示安装成功；false 表示失败
     */
    @Override
    public boolean onSnapshotLoad(final SnapshotReader reader) {
        Objects.requireNonNull(reader, "reader");
        try {
            Path file = Paths.get(reader.getPath()).resolve(SNAPSHOT_FILE);
            if (!Files.isRegularFile(file)) {
                LOGGER.error("CP snapshot file not found: {}", file);
                return false;
            }
            byte[] bytes = Files.readAllBytes(file);
            CpStateSnapshot snapshot = CpStateSnapshotCodec.decode(bytes);
            stateLock.lock();
            try {
                stateMachine.restore(snapshot);
                // 投影缓存整体重建；install 内部会拒绝 appliedIndex 回退。
                projectionCache.install(snapshot);
                lastAppliedIndex = snapshot.appliedIndex();
                appliedCondition.signalAll();
            } finally {
                stateLock.unlock();
            }
            LOGGER.info("CP snapshot loaded: appliedIndex={} bytes={}", snapshot.appliedIndex(), bytes.length);
            return true;
        } catch (IOException e) {
            LOGGER.error("failed to read CP snapshot", e);
            return false;
        } catch (RuntimeException e) {
            LOGGER.error("failed to decode/install CP snapshot", e);
            return false;
        }
    }

    /**
     * 等待本地状态机 apply 追平目标索引（ReadIndex 读等待）。
     *
     * @param targetIndex 目标已提交索引
     * @param timeoutMs   超时时间（毫秒）
     * @return true 表示本地 appliedIndex 已不小于 targetIndex；false 表示超时或被中断
     */
    public boolean awaitApplied(long targetIndex, long timeoutMs) {
        if (lastAppliedIndex >= targetIndex) {
            return true;
        }
        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMs));
        stateLock.lock();
        try {
            while (lastAppliedIndex < targetIndex) {
                if (remainingNanos <= 0L) {
                    return false;
                }
                remainingNanos = appliedCondition.awaitNanos(remainingNanos);
            }
            return true;
        } catch (InterruptedException e) {
            // 保留中断标记，由上层决定是否快速失败。
            Thread.currentThread().interrupt();
            return false;
        } finally {
            stateLock.unlock();
        }
    }

    /** @return 最近已 apply 的 Raft 日志索引 */
    public long lastAppliedIndex() {
        return lastAppliedIndex;
    }

    /** @return 是否处于 Leader 状态 */
    public boolean isLeader() {
        return leader;
    }

    /** @return 底层确定性 CP 状态机 */
    public CpStateMachine stateMachine() {
        return stateMachine;
    }

    /** @return CP 投影缓存 */
    public CpProjectionCache projectionCache() {
        return projectionCache;
    }

    /** @return 指标注册表 */
    public MetricsRegistry metrics() {
        return metrics;
    }

    @Override
    public void onLeaderStart(long term) {
        leader = true;
        LOGGER.info("CP Raft node became leader, term={}", term);
    }

    @Override
    public void onLeaderStop(Status status) {
        leader = false;
        LOGGER.info("CP Raft node stepped down from leader: {}", status);
    }

    @Override
    public void onError(RaftException e) {
        LOGGER.error("CP Raft state machine error: {}", e.getMessage(), e);
    }

    @Override
    public void onConfigurationCommitted(Configuration conf) {
        LOGGER.info("CP Raft configuration committed: {}", conf);
    }

    /**
     * 关闭状态机适配层：停止快照执行器。
     *
     * <p>JRaft shutdown 可能触发一次也可能由节点封装显式调用，因此使用 {@link AtomicBoolean} 保证幂等；
     * 关闭后不再接受新的快照写任务，已提交的写任务允许尽量完成。</p>
     */
    @Override
    public void onShutdown() {
        if (shutdown.compareAndSet(false, true)) {
            leader = false;
            snapshotExecutor.shutdown();
        }
    }
}
