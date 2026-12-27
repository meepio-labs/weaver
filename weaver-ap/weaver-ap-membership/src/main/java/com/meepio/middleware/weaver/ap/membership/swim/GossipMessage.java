package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberState;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * SWIM Gossip 消息（领域模型）：发送方自身状态 + 一段成员状态向量。
 * <p>
 * 反熵语义：接收方逐条按 {@code (upEpoch, incarnation)} 与严重度规则合并，
 * 不是整体覆盖本地成员表。
 */
public final class GossipMessage {
    /** 发送方自身状态。 */
    private final MemberState sender;
    /** 携带的成员状态列表（不可修改）。 */
    private final List<MemberState> members;
    /** 消息发送时刻（毫秒），用于判定 DEAD 谣言是否超出传播保留窗口；0 表示未携带（兼容旧帧）。 */
    private final long sentAtMs;

    /**
     * 构造不带发送时间戳的兼容消息（{@code sentAtMs=0} 表示不做过期判定）。
     *
     * @param sender  发送方状态
     * @param members 成员状态列表
     */
    public GossipMessage(MemberState sender, List<MemberState> members) {
        this(sender, members, 0L);
    }

    /**
     * 构造不可变 Gossip 消息并对成员列表做防御性拷贝。
     *
     * @param sender   发送方状态
     * @param members  成员状态列表
     * @param sentAtMs 消息发送时刻（毫秒），0 表示未携带
     */
    public GossipMessage(MemberState sender, List<MemberState> members, long sentAtMs) {
        this.sender = sender;
        this.members = members == null ? Collections.<MemberState>emptyList()
                : Collections.unmodifiableList(new ArrayList<MemberState>(members));
        this.sentAtMs = sentAtMs;
    }

    /** @return 发送方状态 */
    public MemberState sender() {
        return sender;
    }

    /** @return 成员状态列表 */
    public List<MemberState> members() {
        return members;
    }

    /** @return 消息发送时刻（毫秒），0 表示未携带 */
    public long sentAtMs() {
        return sentAtMs;
    }
}

