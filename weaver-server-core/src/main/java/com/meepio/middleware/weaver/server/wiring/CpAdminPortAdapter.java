package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.service.api.CpControlService;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.write.CpOperationParser;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminPort;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;

import java.util.Objects;

/**
 * CP 管理端口的组合根适配器：把管理 HTTP 模块的通用端口契约桥接到 CP 控制面服务。
 *
 * <p>职责边界（对齐设计 §12.4 管理后台 / §20.1.1 薄适配层）：</p>
 * <ul>
 *   <li>只做协议字段映射、确定性编码与结果转换，不实现任何 CP 业务规则；</li>
 *   <li>写请求严格委托 {@link CpControlService#write}，保留幂等键、客户端声明摘要与已认证主体，
 *       最终由 CP 服务统一完成规范载荷校验、摘要重算、Raft 提案与状态机业务校验；</li>
 *   <li>读请求委托 {@link CpControlService#read}，一致性等级使用领域枚举精确名称解析，
 *       空值交由 CP 服务按默认 {@code READ_INDEX} 处理；</li>
 *   <li>业务失败通过 {@code CpWriteResult.code()} 透传，不在这里转成异常；</li>
 *   <li>共识/传输层 {@link RegistryException} 原样向上抛出，由管理 HTTP 分发层统一映射状态码；</li>
 *   <li>CP 服务返回 null 或非法版本号（负数）属于内部契约破坏，统一映射为 {@code INTERNAL}。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态，依赖的 {@link CpControlService} 要求线程安全。</p>
 *
 * @since 0.1.0
 */
public final class CpAdminPortAdapter implements CpAdminPort {

    /** CP 控制面服务门面，不能为空。 */
    private final CpControlService controlService;

    /**
     * 构造 CP 管理端口适配器。
     *
     * @param controlService CP 控制面服务门面，不能为空
     */
    public CpAdminPortAdapter(CpControlService controlService) {
        this.controlService = Objects.requireNonNull(controlService, "controlService");
    }

    /**
     * 执行一次 CP 管理写请求。
     *
     * <p>执行流程：</p>
     * <ol>
     *   <li>按精确枚举名解析操作类型（非法抛 {@code INVALID_ARGUMENT}）；</li>
     *   <li>把通用 Map 严格映射为强类型 CP 载荷；</li>
     *   <li>对映射结果做确定性二进制编码，得到规范载荷字节；</li>
     *   <li>保留管理请求的幂等键、声明摘要与已认证主体，提交 {@link CpControlService#write}；</li>
     *   <li>把业务结果转换为管理视图，保留 {@code replayed} 标记。</li>
     * </ol>
     *
     * @param request 写请求，不能为空
     * @return 写结果，永不为 null
     * @throws RegistryException 参数非法（{@code INVALID_ARGUMENT}）、共识层错误或内部契约破坏（{@code INTERNAL}）
     */
    @Override
    public CpAdminWriteResult write(CpAdminWriteRequest request) {
        if (request == null) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT, "request must not be null");
        }
        // 操作白名单校验：只接受 CpOperation 枚举精确名称，由 CpOperationParser 统一权威报错。
        CpOperation operation = CpOperationParser.parse(request.operation());
        // 通用 JSON Map -> 强类型载荷：严格类型/字段校验在此完成，失败直接返回 INVALID_ARGUMENT。
        CpWritePayload payload = CpAdminPayloadMapper.map(operation, request.payload());
        // 规范编码：与 gRPC 写入口保持同一套确定性字节，确保 requestHash 与幂等语义一致。
        byte[] canonicalPayload = CpWritePayloadCodec.encode(payload);
        CpWriteInput input = CpWriteInput.of(operation.name(), canonicalPayload,
                request.idempotencyKey(), request.requestHash(), request.principal());
        // 控制面异常（NOT_LEADER/TIMEOUT 等）原样向上抛出，由管理 HTTP 层统一映射。
        CpWriteOutcome outcome = controlService.write(input);
        if (outcome == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP write returned null outcome");
        }
        CpWriteResult result = outcome.result();
        if (result == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP write returned null result");
        }
        // 管理结果模型要求 cpRev 非负；负值说明 CP 内部契约被破坏，映射 INTERNAL 而不是参数错误。
        if (result.cpRev() < 0L) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP write returned negative cpRev: " + result.cpRev());
        }
        return new CpAdminWriteResult(result.code(), result.message(), result.payload(), result.cpRev(),
                result.resourceVersion(), outcome.replayed());
    }

    /**
     * 执行一次 CP 管理读请求。
     *
     * <p>执行流程：解析一致性等级（空值交由 CP 层默认 READ_INDEX）→ 调用 CP 读服务 →
     * 把载荷、cpRev 与实际生效一致性等级转换为管理视图。</p>
     *
     * @param request 读请求，不能为空
     * @return 读结果，永不为 null
     * @throws RegistryException 一致性等级非法（{@code INVALID_ARGUMENT}）、共识层错误或内部契约破坏（{@code INTERNAL}）
     */
    @Override
    public CpAdminReadResult read(CpAdminReadRequest request) {
        if (request == null) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT, "request must not be null");
        }
        ConsistencyLevel level = parseConsistency(request.consistency());
        CpReadOutcome outcome = controlService.read(CpReadInput.of(request.query(), level));
        if (outcome == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP read returned null outcome");
        }
        if (outcome.cpRev() < 0L) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP read returned negative cpRev: " + outcome.cpRev());
        }
        ConsistencyLevel served = outcome.servedConsistency();
        if (served == null) {
            throw new RegistryException(ErrorCode.INTERNAL, "CP read returned null servedConsistency");
        }
        return new CpAdminReadResult(outcome.payload(), outcome.cpRev(), served.name());
    }

    /**
     * 解析读一致性等级：空串/空白返回 {@code null}（使用 CP 默认 READ_INDEX），
     * 非空时只接受 {@link ConsistencyLevel} 枚举精确名称（区分大小写、不裁剪枚举名）。
     *
     * @param raw 请求中的一致性等级名，可为 null/空白
     * @return 一致性等级或 null
     * @throws RegistryException 等级名不受支持时抛 {@code INVALID_ARGUMENT}
     */
    private static ConsistencyLevel parseConsistency(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            return ConsistencyLevel.valueOf(trimmed);
        } catch (IllegalArgumentException e) {
            // 逐字面量尝试解析，报错中带上原始等级名，避免调用方盲猜合法枚举值。
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "unsupported consistency level: " + trimmed);
        }
    }
}
