package com.meepio.middleware.weaver.foundation.hlc;

import com.meepio.middleware.weaver.foundation.time.Clock;

import java.util.Objects;

/**
 * 线程安全的 HLC 生成器，每个节点持有一个实例（当前挂在 {@code ApEngine} / {@code ServiceApState} 上共享）。
 *
 * <p>流程语义：</p>
 * <ul>
 *   <li>{@link #next()}：生成本地事件版本，若墙上时间未前进则递增逻辑计数，保证本节点版本单调；</li>
 *   <li>{@link #observe(Hlc)}：应用任何远端事件前必须调用，把本地时钟推进到"不小于远端"，
 *       使后续本地事件在因果上晚于已见到的远端事件（LWW 裁决依赖此性质）；</li>
 *   <li>{@link #current()}：只读当前状态，不推进时钟，用于诊断/快照。</li>
 * </ul>
 *
 * <p>并发：所有方法均 {@code synchronized}，同一把锁保护 {@code lastPhysicalMs}/{@code lastLogical}，
 * 临界区只有算术运算，不会阻塞。</p>
 */
public final class HlcClock {
    /** 注入的墙上时钟，用于获取物理时间分量。 */
    private final Clock clock;
    /** 本节点 ID，写入生成的 HLC 作为 tie-break。 */
    private final String nodeId;
    /** 上一次生成/观察到的时间戳物理分量；初始为 MIN_VALUE 表示尚未使用。 */
    private long lastPhysicalMs = Long.MIN_VALUE;
    /** 与 lastPhysicalMs 对应的逻辑计数。 */
    private long lastLogical = 0L;

    public HlcClock(Clock clock, String nodeId) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        this.nodeId = nodeId;
    }

    public String nodeId() {
        return nodeId;
    }

    /**
     * 生成本地下一个 HLC 事件版本。
     *
     * <p>流程：读取当前墙上时间；若严格大于上次物理时间，则将物理时间推进、逻辑计数归零；
     * 否则（同一毫秒或时钟回拨）保持上次物理时间并递增逻辑计数，保证版本严格递增。</p>
     *
     * @return 新的、严格大于本节点此前所有 next() 结果的 HLC
     */
    public synchronized Hlc next() {
        long now = clock.currentTimeMillis();
        if (now > lastPhysicalMs) {
            // 物理时间前进：开启新的毫秒窗口，逻辑计数归零。
            lastPhysicalMs = now;
            lastLogical = 0L;
        } else {
            // 同一毫秒内或时钟回拨：物理时间不倒退，靠逻辑计数继续递增。
            lastLogical++;
        }
        return Hlc.of(lastPhysicalMs, lastLogical, nodeId);
    }

    /**
     * 观察一个远端 HLC（通常是刚应用完的远端事件版本），推进本地时钟。
     *
     * <p>规则：取 {@code max(本地物理时间, 本地墙上时间, 远端物理时间)} 作为新物理时间；
     * 若最大值同时来自本地旧状态与远端，则逻辑计数取两者较大值再加一；
     * 若只来自本地旧状态，本地逻辑计数加一；若只来自远端，逻辑计数取远端值加一；
     * 若来自当前墙上时间，逻辑计数归零。这样保证之后 {@link #next()} 生成的版本因果上大于远端。</p>
     *
     * @param remote 已应用的远端事件 HLC，不能为空
     */
    public synchronized void observe(Hlc remote) {
        Objects.requireNonNull(remote, "remote");
        long now = clock.currentTimeMillis();
        // 三方取最大物理时间，确保既不被远端落后时间拖回，也不忽略本地或墙上时间。
        long maxPhysical = Math.max(now, Math.max(lastPhysicalMs, remote.physicalMs()));
        if (maxPhysical == lastPhysicalMs && maxPhysical == remote.physicalMs()) {
            // 本地与远端物理时间相同：逻辑计数跨过双方最大值。
            lastLogical = Math.max(lastLogical, remote.logical()) + 1L;
        } else if (maxPhysical == lastPhysicalMs) {
            // 仅本地旧物理时间最大：沿用本地逻辑计数并递增。
            lastLogical++;
        } else if (maxPhysical == remote.physicalMs()) {
            // 仅远端物理时间最大：从远端逻辑计数之后继续。
            lastLogical = remote.logical() + 1L;
        } else {
            // 墙上时间最大（超过本地与远端）：进入新的物理毫秒，逻辑计数归零。
            lastLogical = 0L;
        }
        lastPhysicalMs = maxPhysical;
    }

    /**
     * 只读当前时钟状态，不推进时钟。
     *
     * @return 当前已记录物理时间与逻辑计数构成的 HLC；尚未使用时物理时间为 0
     */
    public synchronized Hlc current() {
        // 未调用过 next()/observe() 时 lastPhysicalMs 为 MIN_VALUE，对外呈现 0 而不是最小值。
        return Hlc.of(lastPhysicalMs == Long.MIN_VALUE ? 0L : lastPhysicalMs, lastLogical, nodeId);
    }
}
