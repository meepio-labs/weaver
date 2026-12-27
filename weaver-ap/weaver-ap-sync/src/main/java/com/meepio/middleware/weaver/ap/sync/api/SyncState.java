package com.meepio.middleware.weaver.ap.sync.api;

/**
 * 接收端按 {@code (source, service)} 维度的同步状态机（设计文档 §7.3）。
 * <p>
 * 状态迁移路径：
 * <ul>
 *   <li>{@link #LIVE}：正常接收实时变更流；发现 seq 跳号时进入 GAP_BUFFERING；</li>
 *   <li>{@link #GAP_BUFFERING}：实时事件先入有界缓冲，同时向源端区间拉取缺失增量；
 *       补齐回放完成后回到 LIVE；若缓冲溢出或区间已截断，则进入 SNAPSHOT_SYNCING；</li>
 *   <li>{@link #SNAPSHOT_SYNCING}：放弃增量，拉取该服务内部快照做全量对齐，完成后重置 anchor 回到 LIVE。</li>
 * </ul>
 */
public enum SyncState {
    /** 实时同步态，事件按 epoch+seq 顺序即时应用。 */
    LIVE,
    /** 缺口补齐态：实时事件进入有界缓冲，等待区间拉取结果。 */
    GAP_BUFFERING,
    /** 快照对齐态：放弃增量，拉取全量内部快照替换本地视图。 */
    SNAPSHOT_SYNCING
}
