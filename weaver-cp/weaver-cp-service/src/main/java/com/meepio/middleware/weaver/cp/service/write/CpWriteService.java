package com.meepio.middleware.weaver.cp.service.write;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.raft.node.CpRaftNode;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.Arrays;
import java.util.Objects;

/**
 * CP 写服务：完成“解析操作 → 解码并校验规范载荷 → 计算请求摘要 → 提案 Raft”全流程。
 *
 * <p>关键约束（对齐设计 §12 与 CP 幂等约束）：</p>
 * <ul>
 *   <li><b>规范载荷校验</b>：入参字节必须能解码为对应操作载荷，且重新规范编码后与入参逐字节一致；
 *       否则拒绝为 {@code INVALID_ARGUMENT}。原因：幂等冲突判断依赖稳定哈希，
 *       同一语义若存在多种字节表示，会导致相同幂等键被误判冲突或不同请求被误判重放；</li>
 *   <li><b>摘要重算</b>：服务端按 {@link CpRequestHash} 重算摘要；客户端若声明了摘要，必须完全一致；</li>
 *   <li><b>时间戳来源</b>：{@code proposedAtMs} 由 Leader 侧取注入 {@link Clock} 当前时间写入命令并随日志复制，
 *       副本 apply 时只读该值，禁止副本使用本地墙钟；</li>
 *   <li><b>角色边界</b>：本层只做无状态校验与提案编排；业务校验、幂等表读写、状态变更与并发控制
 *       全部在 Raft 状态机内确定性执行，保证多副本一致；</li>
 *   <li><b>错误建模</b>：参数/语法错误抛 {@code INVALID_ARGUMENT}；共识层错误（非 Leader、超时、不可用）
 *       由 {@link CpRaftNode} 抛出的 {@link RegistryException} 原样向上传递；业务失败通过 {@link CpWriteOutcome#result()} 表达。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态（依赖的 {@link CpRaftNode} 与 {@link Clock} 均要求线程安全）。</p>
 */
public final class CpWriteService {
    /** 未指定主体时使用的匿名主体标识；不能为空，满足命令主体非空约束。 */
    public static final String DEFAULT_PRINCIPAL = "anonymous";

    /** CP Raft 节点，不能为空。 */
    private final CpRaftNode raftNode;
    /** 可注入墙上时钟，用于生成 Leader 侧 proposedAtMs，不能为空。 */
    private final Clock clock;

    /**
     * 构造 CP 写服务。
     *
     * @param raftNode CP Raft 节点，不能为空
     * @param clock    Leader 侧时间源，不能为空
     */
    public CpWriteService(CpRaftNode raftNode, Clock clock) {
        this.raftNode = Objects.requireNonNull(raftNode, "raftNode");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 校验并提交一次 CP 写。
     *
     * <p>执行流程：</p>
     * <ol>
     *   <li>解析操作名；</li>
     *   <li>解码载荷 → 重新规范编码 → 与入参逐字节比较，不一致则拒绝；</li>
     *   <li>计算规范请求摘要；客户端声明了摘要时校验一致性；</li>
     *   <li>归一化主体（空 → {@code anonymous}）；</li>
     *   <li>取当前时间作为 {@code proposedAtMs}，构造 {@link CpCommand}；</li>
     *   <li>调用 {@link CpRaftNode#propose(CpCommand)} 并转换为 {@link CpWriteOutcome}。</li>
     * </ol>
     *
     * @param input 写入入参，不能为空
     * @return 写结果（状态机业务结果 + 是否幂等重放）
     * @throws RegistryException 参数非法（{@code INVALID_ARGUMENT}）或共识层错误
     */
    public CpWriteOutcome write(CpWriteInput input) {
        Objects.requireNonNull(input, "input");
        CpOperation operation = CpOperationParser.parse(input.operation());
        byte[] rawPayload = input.payload();
        byte[] canonicalPayload;
        try {
            // 先解码再规范编码：既验证载荷合法，又得到唯一规范字节用于摘要与日志。
            CpWritePayload decoded = CpWritePayloadCodec.decode(operation, rawPayload);
            canonicalPayload = CpWritePayloadCodec.encode(decoded);
        } catch (IllegalArgumentException e) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "invalid CP payload for operation " + operation + ": " + e.getMessage());
        }
        if (!Arrays.equals(rawPayload, canonicalPayload)) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "non-canonical CP payload for operation " + operation);
        }
        String requestHash = CpRequestHash.compute(operation, canonicalPayload);
        String declaredHash = input.requestHash();
        if (!declaredHash.isEmpty() && !declaredHash.equals(requestHash)) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "request_hash does not match computed CP request hash");
        }
        String principal = input.principal().isEmpty() ? DEFAULT_PRINCIPAL : input.principal();
        // 时间戳由 Leader 侧时钟生成并进入日志；状态机 apply 只读该值，保证副本确定性。
        CpCommand command = CpCommand.of(operation, principal, input.idempotencyKey(), requestHash,
                clock.currentTimeMillis(), canonicalPayload);
        CpApplyResult applied = raftNode.propose(command);
        if (applied == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP raft node returned null apply result");
        }
        return CpWriteOutcome.of(applied.result(), applied.replayed());
    }
}
