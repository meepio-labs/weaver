package com.meepio.middleware.weaver.cp.service.support;

import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.node.CpRaftNode;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpRaftStateMachine;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;

import java.util.function.Function;

/**
 * 测试用 {@link CpRaftNode} 桩：记录调用参数并按预置处理器返回结果，不启动真实 Raft。
 *
 * <p>投影缓存使用真实 {@link CpProjectionCache}，测试通过 {@code install(snapshot)} 预置 CP 视图。</p>
 */
public final class FakeCpRaftNode implements CpRaftNode {
    /** 真实投影缓存实例，供读服务与目录服务读取。 */
    private final CpProjectionCache projectionCache = new CpProjectionCache();
    /** 最近一次 propose 的命令，未调用时为 null。 */
    public CpCommand lastCommand;
    /** 最近一次 propose 的超时参数（两参重载），未调用时为 -1。 */
    public long lastProposeTimeoutMs = -1L;
    /** propose 调用次数。 */
    public int proposeCount;
    /** 提案结果处理器；为 null 时抛出未配置异常。 */
    public Function<CpCommand, CpApplyResult> proposeHandler;
    /** 若设置，propose 直接抛出该异常（模拟非 Leader/超时）。 */
    public RuntimeException proposeFailure;
    /** 最近一次 readIndex 的一致性等级。 */
    public ConsistencyLevel lastReadLevel;
    /** 最近一次 readIndex 的超时参数。 */
    public long lastReadTimeoutMs = -1L;
    /** readIndex 调用次数。 */
    public int readIndexCount;
    /** 若设置，readIndex 直接抛出该异常。 */
    public RuntimeException readIndexFailure;
    /** 是否启动。 */
    public boolean started = true;

    @Override
    public void start() {
        started = true;
    }

    @Override
    public boolean isStarted() {
        return started;
    }

    @Override
    public boolean isLeader() {
        return true;
    }

    @Override
    public String leaderId() {
        return "fake-leader";
    }

    @Override
    public CpApplyResult propose(CpCommand command) {
        lastCommand = command;
        proposeCount++;
        if (proposeFailure != null) {
            throw proposeFailure;
        }
        if (proposeHandler == null) {
            throw new IllegalStateException("proposeHandler not configured");
        }
        return proposeHandler.apply(command);
    }

    @Override
    public CpApplyResult propose(CpCommand command, long timeoutMs) {
        lastProposeTimeoutMs = timeoutMs;
        return propose(command);
    }

    @Override
    public long readIndex(ConsistencyLevel level) {
        return readIndex(level, 1000L);
    }

    @Override
    public long readIndex(ConsistencyLevel level, long timeoutMs) {
        lastReadLevel = level;
        lastReadTimeoutMs = timeoutMs;
        readIndexCount++;
        if (readIndexFailure != null) {
            throw readIndexFailure;
        }
        return projectionCache.appliedIndex();
    }

    @Override
    public boolean awaitApplied(long targetIndex, long timeoutMs) {
        return projectionCache.appliedIndex() >= targetIndex;
    }

    @Override
    public long appliedIndex() {
        return projectionCache.appliedIndex();
    }

    @Override
    public CpRaftStateMachine stateMachine() {
        // 服务层测试不涉及 JRaft 状态机适配层，显式失败避免误用。
        throw new UnsupportedOperationException("stateMachine() is not supported by FakeCpRaftNode");
    }

    @Override
    public CpProjectionCache projectionCache() {
        return projectionCache;
    }

    @Override
    public void triggerSnapshot() {
    }

    @Override
    public void shutdown() {
        started = false;
    }
}
