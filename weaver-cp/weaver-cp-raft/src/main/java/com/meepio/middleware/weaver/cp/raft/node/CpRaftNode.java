package com.meepio.middleware.weaver.cp.raft.node;

import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.statemachine.CpRaftStateMachine;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;

/**
 * CP Raft 节点抽象：向上层屏蔽 JRaft API，仅暴露提案、一致性读与生命周期能力。
 *
 * <p>设计约束（对齐设计 §8.5、§12）：</p>
 * <ul>
 *   <li>写提案只能在 Leader 执行，非 Leader 返回 {@code NOT_LEADER}/{@code LEADER_UNKNOWN}；</li>
 *   <li>默认读模式为 {@code READ_INDEX}；{@code LOCAL_CACHE_READ} 必须显式指定；
 *       {@code LEASE_READ} 受全局可选开关控制，租约失效自动降级 ReadIndex；</li>
 *   <li>ReadIndex 成功后必须等待本地状态机 apply 追平该索引，才能读取本地投影，保证线性一致；</li>
 *   <li>所有错误统一抛出携带权威错误码的 {@code RegistryException}，不在本层发明错误码。</li>
 * </ul>
 *
 * <p>线程安全：实现必须支持多线程并发提案与读取。</p>
 */
public interface CpRaftNode {
    /**
     * 启动 Raft 节点（幂等）。
     *
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 启动失败时抛出，错误码为权威枚举
     */
    void start();

    /** @return 节点是否已启动且未关闭 */
    boolean isStarted();

    /** @return 当前节点是否为 Leader */
    boolean isLeader();

    /** @return 当前 Leader 的 peerId 字符串；未知时返回 null */
    String leaderId();

    /**
     * 提交一条 CP 命令并同步等待 apply 结果（使用配置的默认提案超时）。
     *
     * @param command CP 命令，不能为空
     * @return apply 结果（业务失败也通过 {@code result.code()} 表达，不抛异常）
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 非 Leader、超时、节点不可用等
     */
    CpApplyResult propose(CpCommand command);

    /**
     * 提交一条 CP 命令并同步等待 apply 结果。
     *
     * @param command   CP 命令，不能为空
     * @param timeoutMs 等待超时（毫秒），必须为正
     * @return apply 结果
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 非 Leader、超时、节点不可用等
     */
    CpApplyResult propose(CpCommand command, long timeoutMs);

    /**
     * 执行一致性读，返回所需的已提交索引（使用配置的默认读超时）。
     *
     * <p>返回时保证本地状态机 appliedIndex 已不小于返回值，上层可安全读取本地投影视图。</p>
     *
     * @param level 请求的读一致性等级，null 视为 {@code READ_INDEX}
     * @return 读索引（{@code LOCAL_CACHE_READ} 下返回当前本地 appliedIndex）
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 非 Leader、超时、节点不可用等
     */
    long readIndex(ConsistencyLevel level);

    /**
     * 执行一致性读并显式指定超时。
     *
     * @param level     请求的读一致性等级，null 视为 {@code READ_INDEX}
     * @param timeoutMs 读超时（毫秒），必须为正
     * @return 读索引
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 非 Leader、超时、节点不可用等
     */
    long readIndex(ConsistencyLevel level, long timeoutMs);

    /**
     * 等待本地状态机 apply 追平目标索引（通常用于 Watch/ReadIndex 后等待）。
     *
     * @param targetIndex 目标索引
     * @param timeoutMs   超时（毫秒）
     * @return true 表示已追平；false 表示超时或被中断
     */
    boolean awaitApplied(long targetIndex, long timeoutMs);

    /** @return 本地状态机最近已 apply 的索引 */
    long appliedIndex();

    /** @return JRaft 状态机适配层 */
    CpRaftStateMachine stateMachine();

    /** @return CP 投影缓存 */
    CpProjectionCache projectionCache();

    /** 手动触发一次 Raft 快照（仅在 Leader 上生效；触发失败记录日志而不抛出）。 */
    void triggerSnapshot();

    /** 关闭节点并释放线程、端口与存储资源（幂等）。 */
    void shutdown();
}
