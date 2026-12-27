package com.meepio.middleware.weaver.foundation.version;

import java.util.Objects;

/**
 * 合并视图版本二元组 {@code (apRev, cpRev)}。
 *
 * <p>语义（设计 §9.2）：{@code apRev} 是 per-service、per-discovery-node 本地单调版本；
 * {@code cpRev} 是 Raft 全局 {@code appliedIndex}。二元组<b>只在同一个接入节点、同一个客户端连接内</b>
 * 具备去重/丢弃旧版本的意义；SDK 切换节点或重连后必须丢弃本地保存的旧二元组，
 * 以新连接首帧快照为基线。不可变值对象。</p>
 */
public final class ViewVersion implements Comparable<ViewVersion> {
    /** AP 侧服务视图版本，本接入节点本地单调递增。 */
    private final long apRev;
    /** CP 侧版本，当前设计为 Raft 全局 appliedIndex（单调）。 */
    private final long cpRev;

    public ViewVersion(long apRev, long cpRev) {
        // 版本号从 0 起步，负数无意义，直接拒绝以尽早暴露构造错误。
        if (apRev < 0 || cpRev < 0) {
            throw new IllegalArgumentException("revisions must be non-negative");
        }
        this.apRev = apRev;
        this.cpRev = cpRev;
    }

    /** @return 初始版本 {@code (0, 0)}，用于服务首次创建或连接基线 */
    public static ViewVersion initial() {
        return new ViewVersion(0L, 0L);
    }

    /** @return AP 版本分量 */
    public long apRev() {
        return apRev;
    }

    /** @return CP 版本分量 */
    public long cpRev() {
        return cpRev;
    }

    /**
     * 按分量判断支配关系：仅当两个分量都不小于对方、且至少一个严格更大时返回 1。
     *
     * <p>返回 1 表示"本版本不旧于对方"；返回 0 表示完全相等；返回 -1 表示不可比较或更旧
     * （包括一个分量更大、另一个分量更小的交叉场景）。交叉场景下调用方不能直接覆盖本地视图，
     * 需要以服务端完整快照为准。</p>
     *
     * @param other 被比较版本，不能为空
     * @return 1（本版本支配/更新）、0（相等）、-1（更旧或不可比较）
     */
    public int compareDominance(ViewVersion other) {
        if (apRev == other.apRev && cpRev == other.cpRev) {
            return 0;
        }
        if (apRev >= other.apRev && cpRev >= other.cpRev) {
            return 1;
        }
        return -1;
    }

    /** @return 两个版本二元组是否完全相同（重复帧判定） */
    public boolean isDuplicateOf(ViewVersion other) {
        return equals(other);
    }

    /**
     * 判断本版本是否严格旧于对方。
     *
     * @param other 被比较版本
     * @return 当两个分量都不大于对方且不完全相等时为 true
     */
    public boolean isOlderThan(ViewVersion other) {
        return apRev <= other.apRev && cpRev <= other.cpRev && !equals(other);
    }

    /**
     * 字典序比较：先 apRev 再 cpRev。仅用于排序/展示，不用于判定支配关系
     * （交叉版本在词典序下有大小但不可互相覆盖）。
     */
    @Override
    public int compareTo(ViewVersion other) {
        int cmp = Long.compare(apRev, other.apRev);
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(cpRev, other.cpRev);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ViewVersion)) {
            return false;
        }
        ViewVersion that = (ViewVersion) o;
        return apRev == that.apRev && cpRev == that.cpRev;
    }

    @Override
    public int hashCode() {
        return Objects.hash(apRev, cpRev);
    }

    @Override
    public String toString() {
        return "(" + apRev + "," + cpRev + ")";
    }
}
