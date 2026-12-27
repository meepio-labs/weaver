package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;

/**
 * CP 写命令载荷的标记接口。
 *
 * <p>每种 {@link CpOperation} 对应唯一的载荷实现，由 {@code weaver-cp-raft} 的
 * {@code CpPayloadCodec} 负责确定性二进制编解码；载荷只表达业务参数，
 * 不携带 {@code proposedAtMs}/{@code resourceVersion} 等状态机确定性字段，
 * 避免客户端伪造状态元数据破坏多副本一致性。</p>
 */
public interface CpWritePayload {
    /**
     * 载荷对应的操作类型。
     *
     * @return 操作类型，不为 null
     */
    CpOperation operation();
}
