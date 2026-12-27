package com.meepio.middleware.weaver.runtime.queue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

/**
 * 有界 FIFO 队列，所有操作 {@code synchronized} 但临界区极短。
 *
 * <p>语义：{@link #offer(Object)} <b>永不阻塞</b>，队列满返回 false，把溢出显式暴露给调用方
 * （由调用方决定丢弃批次、标记 needSnapshot 或拉取快照），禁止在推送/同步热路径上隐式阻塞。</p>
 *
 * @param <T> 元素类型
 */
public final class BoundedQueue<T> {
    /** 最大容量，构造时固定。 */
    private final int capacity;
    /** 内部双端队列，非线程安全，由实例锁保护。 */
    private final Deque<T> deque = new ArrayDeque<T>();

    /**
     * @param capacity 最大容量，必须为正数
     */
    public BoundedQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.capacity = capacity;
    }

    /**
     * 尾插入队，不阻塞。
     *
     * @param item 入队元素
     * @return 入队成功 true；队列已满返回 false
     */
    public synchronized boolean offer(T item) {
        // 满即拒绝，绝不覆盖旧元素或阻塞调用方。
        if (deque.size() >= capacity) {
            return false;
        }
        deque.addLast(item);
        return true;
    }

    /**
     * 头部出队。
     *
     * @return 队头元素；空队列返回 null
     */
    public synchronized T poll() {
        return deque.pollFirst();
    }

    /** @return 当前队列长度 */
    public synchronized int size() {
        return deque.size();
    }

    /**
     * 一次性取出全部元素并清空队列，按 FIFO 顺序返回不可变快照。
     *
     * @return 不可变元素列表；空队列返回空列表
     */
    public synchronized List<T> drainAll() {
        // 先复制再 clear，返回副本避免调用方遍历时队列被修改。
        List<T> result = new ArrayList<T>(deque);
        deque.clear();
        return Collections.unmodifiableList(result);
    }

    /** @return 队列容量 */
    public int capacity() {
        return capacity;
    }
}
