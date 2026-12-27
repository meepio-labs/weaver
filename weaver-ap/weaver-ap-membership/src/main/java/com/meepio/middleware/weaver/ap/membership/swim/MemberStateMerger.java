package com.meepio.middleware.weaver.ap.membership.swim;

import com.meepio.middleware.weaver.ap.membership.member.MemberRecord;
import com.meepio.middleware.weaver.ap.membership.member.MemberStatus;

import java.util.Objects;

/**
 * SWIM 成员状态裁决器（设计文档 §5.1）：
 * <ol>
 *   <li>优先比较 {@code (upEpoch, incarnation)}，代次更高者胜出；</li>
 *   <li>同代次内按证据严重度合并：{@code DEAD > SUSPECT > ALIVE}；</li>
 *   <li>只有更高代次的 ALIVE 证据可以反驳 SUSPECT/DEAD，并取消已排期的驱逐任务。</li>
 * </ol>
 * 关键反直觉点：同代次下 ALIVE <strong>不</strong>比 SUSPECT/DEAD 优先。否则任意节点转发的
 * 一条同代次 ALIVE 谣言都能把已形成的怀疑/死亡证据擦掉，故障检测会随 gossip 抖动失效。
 * 节点复活必须主动递增 incarnation 发布新的 ALIVE。
 */
public final class MemberStateMerger {
    /** 工具类，不允许实例化。 */
    private MemberStateMerger() {
    }

    /**
     * 合并同一节点的当前记录与新到记录，返回应保留的胜出记录：
     * 代次高者胜；代次相同则严重度更高者胜；完全相等时保留当前记录（幂等）。
     *
     * @throws IllegalArgumentException 两条记录不属于同一节点时抛出
     */
    public static MemberRecord merge(MemberRecord current, MemberRecord incoming) {
        Objects.requireNonNull(current, "current");
        Objects.requireNonNull(incoming, "incoming");
        if (!current.nodeId().equals(incoming.nodeId())) {
            throw new IllegalArgumentException("cannot merge records of different nodes");
        }
        int generation = compareGeneration(current, incoming);
        if (generation > 0) {
            return current;
        }
        if (generation < 0) {
            return incoming;
        }
        return severity(incoming.status()) > severity(current.status()) ? incoming : current;
    }

    /**
     * 判断新到的证据是否会取消已排期的源驱逐任务：仅当当前记录是 DEAD、新记录是 ALIVE
     * 且新记录代次严格更高时返回 true。调用方收到 true 必须真正取消待执行的驱逐任务，
     * 而不仅是把状态改回 ALIVE，避免驱逐任务在延迟窗口后误删恢复节点的实例。
     */
    public static boolean cancelsScheduledEviction(MemberRecord current, MemberRecord incoming) {
        if (current == null || incoming == null) {
            return false;
        }
        if (current.status() != MemberStatus.DEAD) {
            return false;
        }
        return compareGeneration(incoming, current) > 0 && incoming.status() == MemberStatus.ALIVE;
    }

    /** 比较两个记录的 SWIM 代次：先比 upEpoch，再比 incarnation。 */
    private static int compareGeneration(MemberRecord left, MemberRecord right) {
        int cmp = Long.compare(left.upEpoch(), right.upEpoch());
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(left.incarnation(), right.incarnation());
    }

    /** 状态严重度：DEAD(3) &gt; SUSPECT(2) &gt; ALIVE(1)。 */
    private static int severity(MemberStatus status) {
        if (status == MemberStatus.DEAD) {
            return 3;
        }
        if (status == MemberStatus.SUSPECT) {
            return 2;
        }
        return 1;
    }
}
