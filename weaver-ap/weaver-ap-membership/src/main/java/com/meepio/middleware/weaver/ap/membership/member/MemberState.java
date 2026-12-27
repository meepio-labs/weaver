package com.meepio.middleware.weaver.ap.membership.member;

import java.util.Objects;

/**
 * SWIM 成员状态传输对象（领域层）：成员地址、SWIM 代次、状态与 AP epoch 快照。
 * <p>
 * 与 {@link MemberRecord} 的区别：{@code MemberRecord} 只承载故障裁决所需的
 * {@code (upEpoch, incarnation, status)} 三元组；本类额外携带 host/port 与 AP epoch，
 * 用于 gossip 交换、epoch 通告兜底与运维诊断。
 * <p>
 * 不可变值对象，可安全跨线程与跨 RPC 边界传递。
 */
public final class MemberState {
    /** 节点 ID。 */
    private final String nodeId;
    /** 成员通信主机名或 IP。 */
    private final String host;
    /** 成员 gRPC 端口。 */
    private final int port;
    /** SWIM upEpoch。 */
    private final long upEpoch;
    /** SWIM incarnation。 */
    private final long incarnation;
    /** 成员状态。 */
    private final MemberStatus status;
    /** 最近一次状态更新时间（毫秒）。 */
    private final long lastUpdateMs;
    /** 该成员最近已知的 AP 变更流 epoch；回退在服务端被 EpochRegistry 拒绝。 */
    private final long apEpoch;

    /** 构造不可变成员状态并校验必填字段。 */
    public MemberState(String nodeId, String host, int port, long upEpoch, long incarnation,
                       MemberStatus status, long lastUpdateMs, long apEpoch) {
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        if (host == null) {
            throw new IllegalArgumentException("host must not be null");
        }
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.upEpoch = upEpoch;
        this.incarnation = incarnation;
        this.status = Objects.requireNonNull(status, "status");
        this.lastUpdateMs = lastUpdateMs;
        this.apEpoch = apEpoch;
    }

    /** @return 节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return 主机地址 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /** @return SWIM upEpoch */
    public long upEpoch() {
        return upEpoch;
    }

    /** @return SWIM incarnation */
    public long incarnation() {
        return incarnation;
    }

    /** @return 成员状态 */
    public MemberStatus status() {
        return status;
    }

    /** @return 最近更新时间 */
    public long lastUpdateMs() {
        return lastUpdateMs;
    }

    /** @return AP epoch */
    public long apEpoch() {
        return apEpoch;
    }

    /** 转为故障裁决用精简记录（丢弃地址与 AP epoch）。 */
    public MemberRecord toRecord() {
        return new MemberRecord(nodeId, upEpoch, incarnation, status);
    }
}

