package com.meepio.middleware.weaver.ap.sync.gap;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;

/**
 * 缺口补齐期间使用的有界有序缓冲。
 * <p>
 * 使用场景：接收端发现 {@code seq != applied + 1} 进入 GAP_BUFFERING 时，
 * 把后续实时到达的事件按 seq 暂存到本缓冲，同时异步向源端区间拉取缺失事件；
 * 拉取结果应用完后，从这里按 seq 升序回放缓冲，回放完成关闭缓冲恢复正常实时流。
 * <p>
 * 关键约束：
 * <ul>
 *   <li>存储容量有界，溢出时永不阻塞——直接清空并标记 overflow，调用方降级为全量快照同步；</li>
 *   <li>只接受与构造时相同 epoch 的事件，跨 epoch 事件返回 EPOCH_MISMATCH 由上层重置；</li>
 *   <li>同一 seq 重复投递返回 DUPLICATE，保持幂等。</li>
 * </ul>
 * 所有访问方法加锁，保证回调线程与拉取线程安全并发。
 */
public final class GapBuffer {
    /** 本缓冲绑定的源 epoch，跨 epoch 事件一律拒绝。 */
    private final long epoch;
    /** 缓冲条数上限。 */
    private final int capacity;
    /** seq → 事件，按 seq 有序，支持从 appliedSeq 之后尾取回放。 */
    private final TreeMap<Long, ChangeEvent> events = new TreeMap<Long, ChangeEvent>();
    /** 是否已发生溢出；一旦溢出则拒绝后续事件并要求上层走快照对齐。 */
    private boolean overflowed;

    /** 构造缓冲并校验容量为正数。 */
    public GapBuffer(long epoch, int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.epoch = epoch;
        this.capacity = capacity;
    }

    /** 向缓冲区投递一条实时事件，返回投递结果。 */
    public synchronized OfferResult offer(ChangeEvent event) {
        if (event.epoch() != epoch) {
            return OfferResult.EPOCH_MISMATCH;
        }
        if (overflowed) {
            return OfferResult.OVERFLOW;
        }
        if (events.containsKey(event.seq())) {
            return OfferResult.DUPLICATE;
        }
        if (events.size() >= capacity) {
            overflowed = true;
            events.clear();
            return OfferResult.OVERFLOW;
        }
        events.put(event.seq(), event);
        return OfferResult.BUFFERED;
    }

    /**
     * 返回所有 seq 严格大于 {@code appliedSeq} 的缓冲事件，按 seq 升序。
     * 若已溢出返回空列表；返回列表不可变。
     */
    public synchronized List<ChangeEvent> replayFrom(long appliedSeq) {
        if (overflowed) {
            return Collections.emptyList();
        }
        return Collections.unmodifiableList(new ArrayList<ChangeEvent>(events.tailMap(appliedSeq, false).values()));
    }

    /** 是否已溢出（溢出后上层应改走快照对齐）。 */
    public synchronized boolean overflowed() {
        return overflowed;
    }

    /** 当前缓冲事件条数。 */
    public synchronized int size() {
        return events.size();
    }

    /** 返回绑定的 epoch。 */
    public long epoch() {
        return epoch;
    }

    /** 返回容量上限。 */
    public int capacity() {
        return capacity;
    }

    /** 清空缓冲并清除溢出标记，用于补齐完成后关闭缓冲或重新开始。 */
    public synchronized void clear() {
        events.clear();
        overflowed = false;
    }

    /** 投递结果枚举。 */
    public enum OfferResult {
        /** 已成功进入缓冲。 */
        BUFFERED,
        /** 该 seq 已在缓冲中，重复投递。 */
        DUPLICATE,
        /** 事件 epoch 与缓冲不一致，需上层按新 epoch 重置。 */
        EPOCH_MISMATCH,
        /** 缓冲已满（或此前已溢出），上层应降级全量快照。 */
        OVERFLOW
    }
}
