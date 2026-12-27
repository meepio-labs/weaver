package com.meepio.middleware.weaver.ap.core.api;

/**
 * 接收端应用一条远端变更事件后的判定结果。
 * <p>
 * 接收端严格按 {@code (epoch, seq)} 与本地 anchor 校验：
 * <ul>
 *   <li>{@link #APPLIED}：正常应用并推进 anchor；</li>
 *   <li>{@link #DUPLICATE_SEQ}：该 seq 已应用过，直接忽略（幂等回放）；</li>
 *   <li>{@link #OLD_EPOCH}：事件 epoch 小于当前 anchor epoch，属于旧流残留，丢弃；</li>
 *   <li>{@link #NEW_EPOCH_REQUIRED}：事件 epoch 大于当前 anchor epoch，需要先 reset 该 source 状态并重新对齐快照；</li>
 *   <li>{@link #GAP_DETECTED}：seq 跳跃超过 1，需要进入缓冲 + 区间拉取补齐流程；</li>
 *   <li>{@link #IGNORED_LWW}：事件版本被本地更新版本击败（HLC LWW），丢弃该变更。</li>
 * </ul>
 */
public enum ApplyResult {
    /** 事件已成功应用。 */
    APPLIED,
    /** 重复序号，已忽略。 */
    DUPLICATE_SEQ,
    /** 来自更旧 epoch，已忽略。 */
    OLD_EPOCH,
    /** 来自更新的 epoch，需先执行 source reset 再按基线对齐。 */
    NEW_EPOCH_REQUIRED,
    /** 检测到 seq 不连续，需要补拉缺失区间。 */
    GAP_DETECTED,
    /** 被本地更新事件版本击败（Last-Write-Wins），已忽略。 */
    IGNORED_LWW
}
