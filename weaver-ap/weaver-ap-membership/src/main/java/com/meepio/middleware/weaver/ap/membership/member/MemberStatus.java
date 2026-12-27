package com.meepio.middleware.weaver.ap.membership.member;

/**
 * SWIM 成员三态：ALIVE / SUSPECT / DEAD。
 * <p>
 * 业务红线（设计文档 §5）：
 * <ul>
 *   <li>{@link #SUSPECT} 只是怀疑，<strong>不得</strong>触发任何实例下线或 anchor 清理；</li>
 *   <li>只有 {@link #DEAD} 才进入源下线宽限驱逐流程；</li>
 *   <li>同代次内证据严重度 DEAD &gt; SUSPECT &gt; ALIVE；恢复需靠更高 incarnation 的 ALIVE 反驳。</li>
 * </ul>
 */
public enum MemberStatus {
    /** 成员存活，正常参与同步与推送。 */
    ALIVE,
    /** 成员被怀疑失联（探测失败），仅标记，不执行任何驱逐。 */
    SUSPECT,
    /** 成员判定死亡，进入 DEAD 谣言传播窗口与宽限驱逐流程。 */
    DEAD
}
