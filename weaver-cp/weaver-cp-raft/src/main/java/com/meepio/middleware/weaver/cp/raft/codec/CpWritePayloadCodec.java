package com.meepio.middleware.weaver.cp.raft.codec;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpPayloadCodec;

/**
 * CP 写命令载荷编解码的跨模块公开门面。
 *
 * <p>为什么需要这层门面：规范编解码实现位于 {@code cp.raft.internal.codec}，属于 Raft 模块内部包，
 * 按包依赖约束禁止其他模块（如 {@code weaver-cp-service}）直接 import。本类位于 {@code cp.raft.codec}
 * 公开包，仅做参数透传，使服务层、管理适配层与测试可以复用同一套确定性编码，而不复制编解码逻辑、
 * 也不引入跨模块 {@code internal} 依赖。</p>
 *
 * <p>契约约束：</p>
 * <ul>
 *   <li>同一载荷对象与操作类型编码结果逐字节确定，可作为幂等 {@code requestHash} 计算输入与日志载荷；</li>
 *   <li>解码失败统一抛 {@link IllegalArgumentException}，由服务层转换为 {@code INVALID_ARGUMENT}；</li>
 *   <li>无状态工具类，线程安全。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public final class CpWritePayloadCodec {
    /** 工具类禁止实例化。 */
    private CpWritePayloadCodec() {
    }

    /**
     * 按载荷实际类型编码为确定性字节。
     *
     * @param payload 写载荷，不能为空
     * @return 确定性编码字节
     * @throws IllegalArgumentException 载荷为空或不支持的载荷类型时
     */
    public static byte[] encode(CpWritePayload payload) {
        return CpPayloadCodec.encode(payload);
    }

    /**
     * 按操作类型解码载荷，并校验解码结果与操作类型匹配。
     *
     * @param operation 操作类型，不能为空
     * @param bytes     载荷字节，不能为空
     * @return 对应类型的载荷对象
     * @throws IllegalArgumentException 操作类型未知或字节损坏时
     */
    public static CpWritePayload decode(CpOperation operation, byte[] bytes) {
        return CpPayloadCodec.decode(operation, bytes);
    }
}
