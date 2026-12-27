package com.meepio.middleware.weaver.runtime.queue;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link BoundedQueue} 单测：验证满队列 offer 返回 false 不阻塞、
 * drainAll 按 FIFO 取出并清空、poll 空队列返回 null。
 */
class BoundedQueueTest {
    /** 容量 2 的队列：第三个元素被拒，drainAll 返回 FIFO 顺序，空队列 poll 为 null。 */
    @Test
    void offerFailsWhenFullAndDrainReturnsFifoOrder() {
        BoundedQueue<String> queue = new BoundedQueue<String>(2);
        assertThat(queue.offer("a")).isTrue();
        assertThat(queue.offer("b")).isTrue();
        assertThat(queue.offer("c")).isFalse();
        assertThat(queue.size()).isEqualTo(2);
        assertThat(queue.drainAll()).containsExactly("a", "b");
        assertThat(queue.size()).isZero();
        assertThat(queue.offer("d")).isTrue();
        assertThat(queue.poll()).isEqualTo("d");
        assertThat(queue.poll()).isNull();
    }
}
