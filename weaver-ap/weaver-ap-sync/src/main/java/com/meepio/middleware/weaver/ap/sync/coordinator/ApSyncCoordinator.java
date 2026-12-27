package com.meepio.middleware.weaver.ap.sync.coordinator;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.core.api.ApplyResult;
import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.snapshot.InternalApSnapshot;
import com.meepio.middleware.weaver.ap.sync.api.PullChangesCommand;
import com.meepio.middleware.weaver.ap.sync.api.SyncBatch;
import com.meepio.middleware.weaver.ap.sync.api.SyncState;
import com.meepio.middleware.weaver.ap.sync.api.SyncTransport;
import com.meepio.middleware.weaver.ap.sync.gap.GapBuffer;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 节点间 AP 同步协调器：按 {@code (sourceNodeId, serviceKey)} 维护同步状态机，
 * 负责实时事件判定、Gap 缓冲与区间补齐、内部快照对齐、epoch 切换以及墓碑水位透传。
 * <p>
 * 核心不变量（严格对齐设计 v1.2 §7.3 / §7.4）：
 * <ul>
 *   <li><b>新 epoch</b>：收到更大 epoch 立即 {@code resetSourceForNewEpoch} 清空旧流，进入
 *       {@link SyncState#SNAPSHOT_SYNCING} 并缓冲实时事件，快照安装后回放确定 baseline；</li>
 *   <li><b>旧 epoch / 重复 seq</b>：直接丢弃，不推进 apRev；</li>
 *   <li><b>跳号</b>：进入 {@link SyncState#GAP_BUFFERING}，后续实时事件先入有界缓冲；
 *       通过 {@code PullChanges} 补齐缺口，截断、溢出、无进度或重试超限立即升级内部快照；</li>
 *   <li><b>单源 scope</b>：快照对齐只替换该 source 的贡献，不覆盖本节点与其他 source 状态；</li>
 *   <li><b>不阻塞写入</b>：本类所有方法都短暂持锁做内存状态迁移，RPC（transport 调用）一律在锁外执行。</li>
 * </ul>
 * <p>
 * 并发模型：每个 {@code (source, service)} 一个独立的 {@link PeerSyncState}，锁粒度仅限该 key；
 * 不同 key 的同步互不阻塞；同一 key 的状态迁移串行保证不回退。
 */
public final class ApSyncCoordinator {
    /** AP 引擎：本地状态权威与变更应用入口。 */
    private final ApEngine engine;
    /** 全局配置：缓冲上限、批大小、重试上限、回放轮次上限。 */
    private final RegistryConfig config;
    /** 注入时钟，用于退避时间与重试判定。 */
    private final Clock clock;
    /** (sourceNodeId, serviceKey) → 该流同步状态。 */
    private final ConcurrentHashMap<PeerServiceKey, PeerSyncState> states =
            new ConcurrentHashMap<PeerServiceKey, PeerSyncState>();

    /** 构造协调器。 */
    public ApSyncCoordinator(ApEngine engine, RegistryConfig config, Clock clock) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** 接收一条实时变更事件（来自当前在线 source），返回处理结论。 */
    public ReceiveOutcome receive(ChangeEvent event) {
        Objects.requireNonNull(event, "event");
        String source = event.sourceNodeId();
        ServiceKey service = event.instanceKey().serviceKey();
        PeerSyncState state = stateFor(source, service);
        synchronized (state) {
            SourceAnchor anchor = engine.anchor(service, source);
            long currentEpoch = anchor == null ? 0L : anchor.epoch();
            // 规则 1：新 epoch → 清理旧流并进入 SNAPSHOT_SYNCING，实时事件先缓冲。
            if (event.epoch() > currentEpoch) {
                engine.resetSourceForNewEpoch(service, source, event.epoch());
                state.state = SyncState.SNAPSHOT_SYNCING;
                state.epoch = event.epoch();
                state.buffer = new GapBuffer(event.epoch(), config.gapBufferMaxEvents());
                state.pullRetries = 0;
                state.replayRounds = 0;
                state.snapshotRetries = 0;
                state.nextAttemptAtMs = 0L;
                state.lastError = "new epoch " + event.epoch();
                GapBuffer.OfferResult offered = state.buffer.offer(event);
                if (offered == GapBuffer.OfferResult.OVERFLOW) {
                    // 极端情况下单条就溢出（容量配置异常），仍保持快照态等待拉取。
                    resetBufferLocked(state, event.epoch());
                }
                return ReceiveOutcome.BUFFERED_FOR_SNAPSHOT;
            }
            // 规则 2：旧 epoch 事件一律丢弃。
            if (event.epoch() < currentEpoch) {
                return ReceiveOutcome.DROPPED_OLD_EPOCH;
            }
            // 防御性处理：anchor 可能因并发 reset 或首次接收消失。
            // 此时把已应用位置视为 0，后续会在 applyRemoteChange 内按首条事件重建 anchor。
            SourceAnchor liveAnchor = engine.anchor(service, source);
            long appliedSeq = liveAnchor == null ? 0L : liveAnchor.appliedSeq();
            // 规则 4：GAP_BUFFERING / SNAPSHOT_SYNCING 期间实时事件先入缓冲。
            if (state.state != SyncState.LIVE) {
                if (event.seq() <= appliedSeq) {
                    return ReceiveOutcome.DUPLICATE;
                }
                ensureBufferLocked(state, event.epoch());
                GapBuffer.OfferResult offered = state.buffer.offer(event);
                if (offered == GapBuffer.OfferResult.EPOCH_MISMATCH) {
                    // 缓冲绑定的 epoch 与事件不一致（理论上由 ensureBuffer 保证一致，防御分支）：
                    // 新 epoch 立即转快照对齐；旧 epoch 直接丢弃，避免污染当前缓冲。
                    if (event.epoch() > state.epoch) {
                        escalateToSnapshotLocked(state, event.epoch(), "buffer epoch mismatch");
                        return ReceiveOutcome.SNAPSHOT_REQUIRED;
                    }
                    return ReceiveOutcome.DROPPED_OLD_EPOCH;
                }
                if (offered == GapBuffer.OfferResult.OVERFLOW) {
                    escalateToSnapshotLocked(state, event.epoch(), "gap buffer overflow on live event");
                    return ReceiveOutcome.SNAPSHOT_REQUIRED;
                }
                if (offered == GapBuffer.OfferResult.DUPLICATE) {
                    return ReceiveOutcome.DUPLICATE;
                }
                return state.state == SyncState.GAP_BUFFERING
                        ? ReceiveOutcome.BUFFERED_FOR_GAP : ReceiveOutcome.BUFFERED_FOR_SNAPSHOT;
            }
            // 规则 3：LIVE 态按 seq 精确判定。
            if (event.seq() <= appliedSeq) {
                return ReceiveOutcome.DUPLICATE;
            }
            if (event.seq() == appliedSeq + 1L) {
                ApplyResult result = engine.applyRemoteChange(event);
                switch (result) {
                    case APPLIED:
                        return ReceiveOutcome.APPLIED;
                    case IGNORED_LWW:
                        return ReceiveOutcome.IGNORED_LWW;
                    case DUPLICATE_SEQ:
                        return ReceiveOutcome.DUPLICATE;
                    case NEW_EPOCH_REQUIRED:
                        escalateToSnapshotLocked(state, event.epoch(), "unexpected newer epoch while applying");
                        return ReceiveOutcome.SNAPSHOT_REQUIRED;
                    case OLD_EPOCH:
                        return ReceiveOutcome.DROPPED_OLD_EPOCH;
                    case GAP_DETECTED:
                    default:
                        // 理论上不会发生（前面已做 seq 精确校验）；防御性转入 Gap 补齐。
                        startGapLocked(state, event.epoch());
                        state.buffer.offer(event);
                        return ReceiveOutcome.BUFFERED_FOR_GAP;
                }
            }
            // event.seq() > appliedSeq + 1：进入 Gap 补齐流程并缓冲当前事件。
            startGapLocked(state, event.epoch());
            GapBuffer.OfferResult offered = state.buffer.offer(event);
            if (offered == GapBuffer.OfferResult.OVERFLOW) {
                escalateToSnapshotLocked(state, event.epoch(), "gap buffer overflow on gap trigger");
                return ReceiveOutcome.SNAPSHOT_REQUIRED;
            }
            return ReceiveOutcome.BUFFERED_FOR_GAP;
        }
    }

    /**
     * 处理对端启动 epoch 通告：立即清理该 source 旧流并进入内部快照对齐态。
     * <p>
     * 与 {@link #receive(ChangeEvent)} 的新 epoch 分支保持完全一致的语义，
     * 区别是本方法不依赖首条变更事件即可驱动收敛，解决“重启节点无新注册时对端无感知”问题。
     * 回退（newEpoch 不大于本地已记录 epoch）直接忽略，由上层 EpochRegistry 返回 EPOCH_ROLLBACK。
     *
     * @param source     通告的源节点 ID
     * @param serviceKey 需要对齐的服务键
     * @param newEpoch   新 AP epoch
     * @return true 表示确实按新 epoch 重置并转入快照对齐态
     */
    public boolean resetForNewEpoch(String source, ServiceKey serviceKey, long newEpoch) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(serviceKey, "serviceKey");
        PeerSyncState state = stateFor(source, serviceKey);
        synchronized (state) {
            SourceAnchor anchor = engine.anchor(serviceKey, source);
            long currentEpoch = anchor == null ? 0L : anchor.epoch();
            if (newEpoch <= currentEpoch) {
                return false;
            }
            engine.resetSourceForNewEpoch(serviceKey, source, newEpoch);
            escalateToSnapshotLocked(state, newEpoch, "epoch announced " + newEpoch);
            return true;
        }
    }

    /**
     * 批量接收一个同步批次：逐条复用 {@link #receive(ChangeEvent)} 的顺序状态机，
     * 并在批次末尾透传源端截断水位 {@code prunedThroughSeq}，保证接收端墓碑 GC 闭环。
     * <p>
     * 该入口供 gRPC 集群同步流与客户端推送适配层使用，避免调用方重复实现水位透传逻辑。
     * 注意：本方法只做本地内存状态迁移，不触发任何 RPC；Gap/快照补齐由调度线程调用
     * {@link #syncStep(String, String, ServiceKey, SyncTransport)} 推进。
     *
     * @param batch 对端发来的同步批次
     * @return 汇总处理结论（各计数与是否需要立即拉取快照）
     */
    public BatchReceiveOutcome receiveBatch(SyncBatch batch) {
        Objects.requireNonNull(batch, "batch");
        int applied = 0;
        int ignoredLww = 0;
        int duplicate = 0;
        int droppedOldEpoch = 0;
        int buffered = 0;
        boolean needSnapshot = batch.truncated();
        for (ChangeEvent event : batch.events()) {
            ReceiveOutcome outcome = receive(event);
            switch (outcome) {
                case APPLIED:
                    applied++;
                    break;
                case IGNORED_LWW:
                    ignoredLww++;
                    break;
                case DUPLICATE:
                    duplicate++;
                    break;
                case DROPPED_OLD_EPOCH:
                    droppedOldEpoch++;
                    break;
                case BUFFERED_FOR_GAP:
                case BUFFERED_FOR_SNAPSHOT:
                    buffered++;
                    break;
                case SNAPSHOT_REQUIRED:
                    needSnapshot = true;
                    break;
                default:
                    break;
            }
        }
        // 源端截断水位：仅针对本批次声明的 (source, epoch)，单调推进并清理本地墓碑。
        if (batch.prunedThroughSeq() > 0L) {
            engine.applyPrunedThroughSeq(batch.serviceKey(), batch.sourceNodeId(),
                    batch.epoch(), batch.prunedThroughSeq());
        }
        return new BatchReceiveOutcome(applied, ignoredLww, duplicate, droppedOldEpoch,
                buffered, needSnapshot);
    }

    /**
     * 执行一次同步推进：根据当前状态调用 transport 做 PullChanges 或 FetchInternalSnapshot；
     * RPC 在锁外执行，结果回到锁内原子应用。可由调度线程周期调用，也可在收到 Gap 后立即调用。
     *
     * @param peer       提供数据的对等节点 ID（通常就是 source 节点或其代理）
     * @param source     源节点 ID
     * @param serviceKey 服务键
     * @param transport  同步传输实现
     * @return 本次推进结果
     */
    public StepOutcome syncStep(String peer, String source, ServiceKey serviceKey, SyncTransport transport) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(serviceKey, "serviceKey");
        Objects.requireNonNull(transport, "transport");
        PeerSyncState state = states.get(new PeerServiceKey(source, serviceKey));
        if (state == null) {
            return StepOutcome.NOOP;
        }
        // 最多两轮：Gap 判定升级快照后，同一轮直接尝试拉取快照，减少一次调度延迟。
        for (int attempt = 0; attempt < 2; attempt++) {
            SyncState mode;
            long now = clock.currentTimeMillis();
            synchronized (state) {
                if (state.nextAttemptAtMs > now) {
                    return StepOutcome.AWAITING_RETRY;
                }
                mode = state.state;
            }
            if (mode == SyncState.LIVE) {
                return StepOutcome.NOOP;
            }
            StepOutcome outcome = mode == SyncState.GAP_BUFFERING
                    ? syncGap(peer, source, serviceKey, transport, state)
                    : syncSnapshot(peer, source, serviceKey, transport, state);
            if (outcome != StepOutcome.ESCALATED) {
                return outcome;
            }
        }
        return StepOutcome.AWAITING_RETRY;
    }

    /** Gap 补齐步骤：拉取区间增量 → 按 seq 应用 → 回放缓冲；异常升级快照。 */
    private StepOutcome syncGap(String peer, String source, ServiceKey service, SyncTransport transport,
                                PeerSyncState state) {
        final long epoch;
        final long appliedSeq;
        synchronized (state) {
            if (state.state != SyncState.GAP_BUFFERING) {
                return StepOutcome.NOOP;
            }
            SourceAnchor anchor = engine.anchor(service, source);
            if (anchor == null || anchor.epoch() != state.epoch) {
                escalateToSnapshotLocked(state, state.epoch, "anchor missing or epoch changed before gap pull");
                return StepOutcome.ESCALATED;
            }
            epoch = anchor.epoch();
            appliedSeq = anchor.appliedSeq();
        }
        // 锁外执行 RPC：绝不阻塞分片状态与其他服务同步。
        PullChangesCommand command = new PullChangesCommand(source, service, epoch, appliedSeq, 0L,
                config.clusterSyncBatchMaxEvents());
        SyncBatch batch = transport.pullChanges(peer, command);
        synchronized (state) {
            if (state.state != SyncState.GAP_BUFFERING || state.epoch != epoch) {
                return StepOutcome.NOOP;
            }
            if (batch == null) {
                return retryOrEscalateLocked(state, "pull changes failed or timed out");
            }
            if (batch.epoch() != epoch) {
                escalateToSnapshotLocked(state, epoch, "source epoch advanced to " + batch.epoch());
                return StepOutcome.ESCALATED;
            }
            if (batch.truncated()) {
                escalateToSnapshotLocked(state, epoch, "pull range truncated");
                return StepOutcome.ESCALATED;
            }
            long beforeApplied = appliedSeq;
            for (ChangeEvent event : batch.events()) {
                ApplyResult result = engine.applyRemoteChange(event);
                if (result == ApplyResult.NEW_EPOCH_REQUIRED) {
                    escalateToSnapshotLocked(state, epoch, "newer epoch inside pull batch");
                    return StepOutcome.ESCALATED;
                }
                if (result == ApplyResult.GAP_DETECTED) {
                    // 源端返回的事件不连续：不重试无意义区间，直接升级快照。
                    escalateToSnapshotLocked(state, epoch, "pull batch not contiguous");
                    return StepOutcome.ESCALATED;
                }
            }
            if (batch.prunedThroughSeq() > 0L) {
                engine.applyPrunedThroughSeq(service, source, epoch, batch.prunedThroughSeq());
            }
            SourceAnchor after = engine.anchor(service, source);
            long afterApplied = after == null ? appliedSeq : after.appliedSeq();
            if (batch.events().isEmpty() && afterApplied == beforeApplied) {
                return retryOrEscalateLocked(state, "pull returned no progress");
            }
            state.pullRetries = 0;
            // 应用完区间后回放缓冲；仍有缺口则继续等待下一次 Gap 补齐。
            ReplayResult replay = replayBufferLocked(state, source, service);
            if (replay == ReplayResult.SNAPSHOT_ESCALATED) {
                return StepOutcome.ESCALATED;
            }
            if (replay == ReplayResult.COMPLETED) {
                state.state = SyncState.LIVE;
                state.buffer = null;
                state.replayRounds = 0;
                state.pullRetries = 0;
                state.lastError = "";
                return StepOutcome.GAP_REPAIRED;
            }
            return StepOutcome.AWAITING_RETRY;
        }
    }

    /** 内部快照对齐步骤：拉取单 source scope 内部快照 → 安装 → 回放缓冲。 */
    private StepOutcome syncSnapshot(String peer, String source, ServiceKey service, SyncTransport transport,
                                     PeerSyncState state) {
        final long epoch;
        synchronized (state) {
            if (state.state != SyncState.SNAPSHOT_SYNCING) {
                return StepOutcome.NOOP;
            }
            epoch = state.epoch;
        }
        // 锁外执行 RPC：内部快照服务端可能较慢，不阻塞任何状态锁。
        InternalApSnapshot snapshot = transport.fetchInternalSnapshot(peer, service, source);
        synchronized (state) {
            if (state.state != SyncState.SNAPSHOT_SYNCING) {
                return StepOutcome.NOOP;
            }
            if (snapshot == null) {
                return retrySnapshotLocked(state, "fetch internal snapshot failed");
            }
            boolean installed = engine.installSourceSnapshot(service, source, snapshot);
            if (!installed) {
                return retrySnapshotLocked(state, "internal snapshot rejected by validation");
            }
            state.snapshotRetries = 0;
            state.pullRetries = 0;
            SourceAnchor installedAnchor = engine.anchor(service, source);
            if (installedAnchor == null) {
                return retrySnapshotLocked(state, "snapshot installed without anchor");
            }
            // 快照返回的 epoch 若已推进到更新版本，旧 epoch 缓冲全部失效。
            if (installedAnchor.epoch() != state.epoch) {
                state.epoch = installedAnchor.epoch();
                state.buffer = new GapBuffer(installedAnchor.epoch(), config.gapBufferMaxEvents());
                state.state = SyncState.LIVE;
                state.lastError = "";
                return StepOutcome.SNAPSHOT_INSTALLED;
            }
            ReplayResult replay = replayBufferLocked(state, source, service);
            if (replay == ReplayResult.SNAPSHOT_ESCALATED) {
                return StepOutcome.ESCALATED;
            }
            if (replay == ReplayResult.COMPLETED) {
                state.state = SyncState.LIVE;
                state.buffer = null;
                state.replayRounds = 0;
                state.lastError = "";
                return StepOutcome.SNAPSHOT_INSTALLED;
            }
            // 回放后仍有缺口：转入 GAP_BUFFERING，由下一次 syncStep 拉区间补齐。
            state.state = SyncState.GAP_BUFFERING;
            state.replayRounds = 0;
            state.pullRetries = 0;
            state.nextAttemptAtMs = 0L;
            return StepOutcome.SNAPSHOT_INSTALLED;
        }
    }

    /**
     * 在已持有 state 锁的前提下回放缓冲：循环应用与 anchor 连续的事件；
     * 若存在无法连续应用的事件，轮次超限升级快照，否则保持 GAP_BUFFERING 等待区间补齐。
     */
    private ReplayResult replayBufferLocked(PeerSyncState state, String source, ServiceKey service) {
        if (state.buffer == null) {
            return ReplayResult.COMPLETED;
        }
        if (state.buffer.overflowed()) {
            escalateToSnapshotLocked(state, state.epoch, "gap buffer overflowed during replay");
            return ReplayResult.SNAPSHOT_ESCALATED;
        }
        SourceAnchor anchor = engine.anchor(service, source);
        if (anchor == null) {
            return ReplayResult.PENDING_GAP;
        }
        while (true) {
            if (state.buffer.epoch() != anchor.epoch()) {
                // epoch 已更新，缓冲属于旧 epoch：丢弃并关闭。
                state.buffer = new GapBuffer(anchor.epoch(), config.gapBufferMaxEvents());
                state.epoch = anchor.epoch();
                return ReplayResult.COMPLETED;
            }
            List<ChangeEvent> pending = state.buffer.replayFrom(anchor.appliedSeq());
            if (pending.isEmpty()) {
                return ReplayResult.COMPLETED;
            }
            boolean progressed = false;
            for (ChangeEvent event : pending) {
                if (event.seq() <= anchor.appliedSeq()) {
                    continue;
                }
                if (event.seq() != anchor.appliedSeq() + 1L) {
                    // 遇到新的缺口：停止本轮，交给外层判断轮次或发起 Gap 拉取。
                    break;
                }
                ApplyResult result = engine.applyRemoteChange(event);
                if (result == ApplyResult.NEW_EPOCH_REQUIRED) {
                    escalateToSnapshotLocked(state, anchor.epoch(), "newer epoch during buffer replay");
                    return ReplayResult.SNAPSHOT_ESCALATED;
                }
                anchor = engine.anchor(service, source);
                if (anchor == null) {
                    return ReplayResult.PENDING_GAP;
                }
                progressed = true;
            }
            // 再检查一次是否还有剩余事件，决定是继续回放还是存在真实缺口。
            List<ChangeEvent> remaining = state.buffer.replayFrom(anchor.appliedSeq());
            if (remaining.isEmpty()) {
                return ReplayResult.COMPLETED;
            }
            if (!progressed) {
                state.replayRounds++;
                if (state.replayRounds > config.gapReplayMaxRounds()) {
                    escalateToSnapshotLocked(state, state.epoch, "too many gap replay rounds without progress");
                    return ReplayResult.SNAPSHOT_ESCALATED;
                }
                return ReplayResult.PENDING_GAP;
            }
            // 有进度但仍有缺口：继续循环（下一次迭代若无进度会走上面的轮次判定）。
        }
    }

    /** 失败重试或升级快照：重试次数达上限立即升级。 */
    private StepOutcome retryOrEscalateLocked(PeerSyncState state, String reason) {
        state.pullRetries++;
        state.lastError = reason;
        if (state.pullRetries >= config.gapPullMaxRetries()) {
            escalateToSnapshotLocked(state, state.epoch, reason + " (retries exhausted)");
            return StepOutcome.ESCALATED;
        }
        state.nextAttemptAtMs = clock.currentTimeMillis() + config.gapPullRetryIntervalMs();
        return StepOutcome.AWAITING_RETRY;
    }

    /** 快照拉取失败：指数退避重试，不部分应用损坏/缺失快照。 */
    private StepOutcome retrySnapshotLocked(PeerSyncState state, String reason) {
        state.snapshotRetries++;
        state.lastError = reason;
        long base = config.gapPullRetryIntervalMs();
        long shift = Math.min(state.snapshotRetries - 1, 6);
        long backoff = base << shift;
        state.nextAttemptAtMs = clock.currentTimeMillis() + backoff;
        return StepOutcome.AWAITING_RETRY;
    }

    /** 升级为内部快照状态：保留/重建该 epoch 的有界缓冲，清零重试计数并立即允许尝试。 */
    private void escalateToSnapshotLocked(PeerSyncState state, long epoch, String reason) {
        state.state = SyncState.SNAPSHOT_SYNCING;
        state.epoch = epoch;
        state.pullRetries = 0;
        state.replayRounds = 0;
        state.snapshotRetries = 0;
        state.nextAttemptAtMs = 0L;
        state.lastError = reason;
        resetBufferLocked(state, epoch);
    }

    /** 重建指定 epoch 的有界缓冲（丢弃旧的溢出/旧 epoch 缓冲）。 */
    private void resetBufferLocked(PeerSyncState state, long epoch) {
        state.buffer = new GapBuffer(epoch, config.gapBufferMaxEvents());
    }

    /** 确保缓冲存在且绑定当前 epoch；不匹配时重建。 */
    private void ensureBufferLocked(PeerSyncState state, long epoch) {
        if (state.buffer == null || state.buffer.epoch() != epoch) {
            state.buffer = new GapBuffer(epoch, config.gapBufferMaxEvents());
        }
    }

    /** 进入 Gap 补齐态并初始化缓冲。 */
    private void startGapLocked(PeerSyncState state, long epoch) {
        state.state = SyncState.GAP_BUFFERING;
        state.epoch = epoch;
        state.pullRetries = 0;
        state.replayRounds = 0;
        state.nextAttemptAtMs = 0L;
        state.lastError = "sequence gap detected";
        resetBufferLocked(state, epoch);
    }

    /**
     * 外部修复触发：请求按 Gap 增量修复（摘要 anchor 比较后落后且区间可拉取时使用）。
     * 若本地尚无该源 anchor 或处于快照态则保持/升级快照。
     */
    public void requestGapRepair(String source, ServiceKey serviceKey) {
        PeerSyncState state = stateFor(source, serviceKey);
        synchronized (state) {
            if (state.state == SyncState.SNAPSHOT_SYNCING) {
                return;
            }
            SourceAnchor anchor = engine.anchor(serviceKey, source);
            if (anchor == null) {
                requestSnapshotLocked(state, source, serviceKey, 0L, "digest repair without anchor");
                return;
            }
            state.state = SyncState.GAP_BUFFERING;
            state.epoch = anchor.epoch();
            state.pullRetries = 0;
            state.replayRounds = 0;
            state.nextAttemptAtMs = 0L;
            state.lastError = "digest repair requested";
            if (state.buffer == null || state.buffer.epoch() != anchor.epoch()) {
                state.buffer = new GapBuffer(anchor.epoch(), config.gapBufferMaxEvents());
            }
        }
    }

    /**
     * 外部修复触发：强制对指定 source 做内部快照对齐（摘要不一致且无法增量修复时使用）。
     */
    public void requestSnapshot(String source, ServiceKey serviceKey, String reason) {
        PeerSyncState state = stateFor(source, serviceKey);
        synchronized (state) {
            SourceAnchor anchor = engine.anchor(serviceKey, source);
            long epoch = anchor == null ? state.epoch : anchor.epoch();
            requestSnapshotLocked(state, source, serviceKey, epoch, reason == null ? "snapshot requested" : reason);
        }
    }

    /** 在持锁上下文内把状态拉起为 SNAPSHOT_SYNCING。 */
    private void requestSnapshotLocked(PeerSyncState state, String source, ServiceKey serviceKey,
                                       long epoch, String reason) {
        state.state = SyncState.SNAPSHOT_SYNCING;
        state.epoch = epoch;
        state.pullRetries = 0;
        state.replayRounds = 0;
        state.snapshotRetries = 0;
        state.nextAttemptAtMs = 0L;
        state.lastError = reason;
        if (state.buffer == null || state.buffer.epoch() != epoch) {
            state.buffer = new GapBuffer(epoch, config.gapBufferMaxEvents());
        }
    }

    /** 透传源端截断水位：委托 AP 引擎清理本地墓碑，单调不回退。 */
    public boolean applyPrunedThroughSeq(String source, ServiceKey serviceKey, long epoch, long watermark) {
        return engine.applyPrunedThroughSeq(serviceKey, source, epoch, watermark);
    }

    /** 查询当前同步状态（诊断/管理接口/测试用）。 */
    public SyncStatus status(String source, ServiceKey serviceKey) {
        PeerSyncState state = states.get(new PeerServiceKey(source, serviceKey));
        if (state == null) {
            return new SyncStatus(SyncState.LIVE, 0L, 0, 0, "");
        }
        return snapshotOf(state);
    }

    /**
     * 查询当前同步状态；若该 (source, service) 从未建立同步状态机则返回 {@code null}。
     * <p>
     * 与 {@link #status(String, ServiceKey)} 的区别：后者对未知键伪造一个「LIVE、epoch=0」的默认状态，
     * 便于测试与内部诊断；管理面查询需要区分「没有这条同步流」与「同步流正常」，因此使用本方法，
     * 由适配器把 {@code null} 映射为 NOT_FOUND，而不是输出一条并不存在的伪记录。
     *
     * @param source     源节点 ID，不能为空
     * @param serviceKey 服务键，不能为空
     * @return 只读同步状态快照；不存在时返回 null
     */
    public SyncStatus statusOrNull(String source, ServiceKey serviceKey) {
        PeerSyncState state = states.get(new PeerServiceKey(source, serviceKey));
        return state == null ? null : snapshotOf(state);
    }

    /**
     * 返回当前所有已建立的 (source, service) 同步状态只读快照列表。
     * <p>
     * 遍历 {@code ConcurrentHashMap} 得到的顺序不稳定，因此适配器侧排序后再分页；
     * 每个状态都在其 monitor 内拷贝为不可变 {@link SyncStatus}，不在返回列表上继续持有任何锁。
     *
     * @return 不可变状态列表（每条含源节点、服务键与状态快照）
     */
    public java.util.List<StatusEntry> statusEntries() {
        java.util.List<StatusEntry> result = new java.util.ArrayList<StatusEntry>(states.size());
        for (java.util.Map.Entry<PeerServiceKey, PeerSyncState> entry : states.entrySet()) {
            PeerServiceKey key = entry.getKey();
            result.add(new StatusEntry(key.sourceNodeId(), key.serviceKey(), snapshotOf(entry.getValue())));
        }
        return java.util.Collections.unmodifiableList(result);
    }

    /**
     * 在持有该状态 monitor 的前提下拷贝一份只读状态快照。
     * <p>
     * 拷贝而非直接暴露 {@link PeerSyncState}，保证调用方拿到的是某一时刻的稳定读数，
     * 后继状态迁移不会影响已返回的对象。
     *
     * @param state 同步状态机内部状态
     * @return 只读状态快照
     */
    private static SyncStatus snapshotOf(PeerSyncState state) {
        synchronized (state) {
            int buffered = state.buffer == null ? 0 : state.buffer.size();
            return new SyncStatus(state.state, state.epoch, buffered, state.pullRetries, state.lastError);
        }
    }

    /** 是否存在需要推进的同步任务（Gap/快照态）。 */
    public boolean hasPendingWork() {
        for (PeerSyncState state : states.values()) {
            synchronized (state) {
                if (state.state != SyncState.LIVE && state.buffer != null && state.buffer.size() > 0) {
                    return true;
                }
                if (state.state != SyncState.LIVE && state.nextAttemptAtMs <= clock.currentTimeMillis()) {
                    return true;
                }
            }
        }
        return false;
    }

    /** 返回所有存在待推进同步任务的 (source, service) 键列表。 */
    public java.util.List<PeerServiceKey> pendingKeys() {
        java.util.List<PeerServiceKey> result = new java.util.ArrayList<PeerServiceKey>();
        for (java.util.Map.Entry<PeerServiceKey, PeerSyncState> entry : states.entrySet()) {
            PeerSyncState state = entry.getValue();
            synchronized (state) {
                if (state.state != SyncState.LIVE) {
                    result.add(entry.getKey());
                }
            }
        }
        return result;
    }

    /** 获取或创建 (source, service) 同步状态。 */
    private PeerSyncState stateFor(String source, ServiceKey serviceKey) {
        PeerServiceKey key = new PeerServiceKey(source, serviceKey);
        PeerSyncState existing = states.get(key);
        if (existing != null) {
            return existing;
        }
        PeerSyncState created = new PeerSyncState();
        PeerSyncState raced = states.putIfAbsent(key, created);
        return raced == null ? created : raced;
    }

    /** 单条实时事件的接收结论。 */
    public enum ReceiveOutcome {
        /** 已按顺序应用，状态可能变化（apRev 是否推进由 LWW 决定）。 */
        APPLIED,
        /** 已按顺序处理但被 LWW 忽略（anchor 推进、apRev 不变）。 */
        IGNORED_LWW,
        /** 重复或旧 seq，丢弃。 */
        DUPLICATE,
        /** 旧 epoch 事件，丢弃。 */
        DROPPED_OLD_EPOCH,
        /** 已进入 Gap 缓冲，等待区间补齐。 */
        BUFFERED_FOR_GAP,
        /** 已进入快照缓冲，等待内部快照对齐后回放。 */
        BUFFERED_FOR_SNAPSHOT,
        /** 缓冲溢出或状态异常，需要立即拉取内部快照。 */
        SNAPSHOT_REQUIRED
    }

    /** 批量接收汇总结果（只读值对象，供调用方统计指标与判定后续动作）。 */
    public static final class BatchReceiveOutcome {
        /** 成功按序应用的事件数。 */
        private final int applied;
        /** 按序处理但被 LWW 忽略的事件数。 */
        private final int ignoredLww;
        /** 重复或旧 seq 被丢弃的事件数。 */
        private final int duplicate;
        /** 旧 epoch 被丢弃的事件数。 */
        private final int droppedOldEpoch;
        /** 进入 Gap/快照缓冲的事件数。 */
        private final int buffered;
        /** 是否需要立即触发内部快照对齐（截断、溢出等场景）。 */
        private final boolean needSnapshot;

        /** 构造只读汇总结果。 */
        BatchReceiveOutcome(int applied, int ignoredLww, int duplicate, int droppedOldEpoch,
                            int buffered, boolean needSnapshot) {
            this.applied = applied;
            this.ignoredLww = ignoredLww;
            this.duplicate = duplicate;
            this.droppedOldEpoch = droppedOldEpoch;
            this.buffered = buffered;
            this.needSnapshot = needSnapshot;
        }

        /** @return 成功应用事件数 */
        public int applied() {
            return applied;
        }

        /** @return 被 LWW 忽略事件数 */
        public int ignoredLww() {
            return ignoredLww;
        }

        /** @return 重复事件数 */
        public int duplicate() {
            return duplicate;
        }

        /** @return 旧 epoch 丢弃事件数 */
        public int droppedOldEpoch() {
            return droppedOldEpoch;
        }

        /** @return 进入缓冲的事件数 */
        public int buffered() {
            return buffered;
        }

        /** @return 是否需要触发内部快照对齐 */
        public boolean needSnapshot() {
            return needSnapshot;
        }
    }

    /** 单次同步推进的结果。 */
    public enum StepOutcome {
        /** 当前无需推进（LIVE）。 */
        NOOP,
        /** Gap 已补齐并回到 LIVE。 */
        GAP_REPAIRED,
        /** 内部快照已安装并完成可回放部分。 */
        SNAPSHOT_INSTALLED,
        /** 本次失败，按退避时间下次再试。 */
        AWAITING_RETRY,
        /** Gap 内部已升级为快照态，调用方可在同一轮继续或下次调度处理。 */
        ESCALATED
    }

    /** 缓冲回放内部结果。 */
    private enum ReplayResult {
        /** 缓冲已全部回放完成并处于连续位置。 */
        COMPLETED,
        /** 仍存在缺口，需要继续 PullChanges。 */
        PENDING_GAP,
        /** 回放轮次超限，已升级快照。 */
        SNAPSHOT_ESCALATED
    }

    /** 对外的同步状态只读快照（管理后台/诊断/测试用）。 */
    public static final class SyncStatus {
        /** 当前同步状态。 */
        private final SyncState state;
        /** 当前追踪的 epoch。 */
        private final long epoch;
        /** 缓冲中的事件条数。 */
        private final int bufferedEvents;
        /** 当前连续失败重试次数。 */
        private final int retries;
        /** 最近一次原因/错误描述。 */
        private final String lastError;

        /** 构造只读状态快照。 */
        SyncStatus(SyncState state, long epoch, int bufferedEvents, int retries, String lastError) {
            this.state = state;
            this.epoch = epoch;
            this.bufferedEvents = bufferedEvents;
            this.retries = retries;
            this.lastError = lastError;
        }

        /** @return 同步状态 */
        public SyncState state() {
            return state;
        }

        /** @return 当前追踪 epoch */
        public long epoch() {
            return epoch;
        }

        /** @return 缓冲事件条数 */
        public int bufferedEvents() {
            return bufferedEvents;
        }

        /** @return 重试次数 */
        public int retries() {
            return retries;
        }

        /** @return 最近错误描述 */
        public String lastError() {
            return lastError;
        }
    }

    /** (sourceNodeId, serviceKey) 复合键。 */
    public static final class PeerServiceKey {
        /** 源节点 ID。 */
        private final String sourceNodeId;
        /** 服务键。 */
        private final ServiceKey serviceKey;

        /** 构造复合键。 */
        public PeerServiceKey(String sourceNodeId, ServiceKey serviceKey) {
            this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
            this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        }

        /** @return 源节点 ID */
        public String sourceNodeId() {
            return sourceNodeId;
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
            return sourceNodeId.equals(that.sourceNodeId) && serviceKey.equals(that.serviceKey);
        }

        @Override
        public int hashCode() {
            return Objects.hash(sourceNodeId, serviceKey);
        }
    }

    /**
     * 单条同步状态记录：源节点 ID + 服务键 + 该流的只读状态快照。
     * <p>
     * 专用于管理面分页列表（{@code /sync/status}），把「这是哪条流」与「流当前状态」绑在一起，
     * 避免调用方只拿到状态却不知道对应 source/service。
     */
    public static final class StatusEntry {
        /** 源节点 ID。 */
        private final String sourceNodeId;
        /** 服务键。 */
        private final ServiceKey serviceKey;
        /** 该流当前同步状态快照。 */
        private final SyncStatus status;

        /**
         * 构造单条同步状态记录。
         *
         * @param sourceNodeId 源节点 ID，不能为空
         * @param serviceKey   服务键，不能为空
         * @param status       状态快照，不能为空
         */
        StatusEntry(String sourceNodeId, ServiceKey serviceKey, SyncStatus status) {
            this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
            this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
            this.status = Objects.requireNonNull(status, "status");
        }

        /** @return 源节点 ID */
        public String sourceNodeId() {
            return sourceNodeId;
        }

        /** @return 服务键 */
        public ServiceKey serviceKey() {
            return serviceKey;
        }

        /** @return 状态快照 */
        public SyncStatus status() {
            return status;
        }
    }

    /** 单个 (source, service) 同步状态（所有字段由自身 monitor 保护）。 */
    private static final class PeerSyncState {
        /** 当前同步状态，默认 LIVE。 */
        SyncState state = SyncState.LIVE;
        /** 当前追踪的 epoch。 */
        long epoch;
        /** Gap/快照期间的有界缓冲。 */
        GapBuffer buffer;
        /** Gap 拉取连续失败次数。 */
        int pullRetries;
        /** 缓冲回放无进度轮次。 */
        int replayRounds;
        /** 快照拉取连续失败次数。 */
        int snapshotRetries;
        /** 允许下一次尝试的毫秒时间（退避）。 */
        long nextAttemptAtMs;
        /** 最近一次原因/错误描述。 */
        String lastError = "";
    }
}
