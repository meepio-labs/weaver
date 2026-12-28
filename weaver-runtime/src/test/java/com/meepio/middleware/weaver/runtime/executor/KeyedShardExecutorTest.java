package com.meepio.middleware.weaver.runtime.executor;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link KeyedShardExecutor} 单测：验证同一 key 固定线程串行执行、
 * 提交顺序保持与队列深度统计。
 */
class KeyedShardExecutorTest {
    /** 同一 key 的 50 个任务始终在同一线程按提交顺序执行（分片串行语义）。 */
    @Test
    void sameKeyAlwaysRunsOnSameThreadInSubmissionOrder() throws Exception {
        KeyedShardExecutor executor = new KeyedShardExecutor(4, "test", 128);
        try {
            List<Integer> order = Collections.synchronizedList(new ArrayList<Integer>());
            List<String> threads = Collections.synchronizedList(new ArrayList<String>());
            List<Future<?>> futures = new ArrayList<Future<?>>();
            for (int i = 0; i < 50; i++) {
                final int value = i;
                futures.add(executor.submit("service-a", () -> {
                    order.add(value);
                    threads.add(Thread.currentThread().getName());
                }));
            }
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
            assertThat(order).hasSize(50);
            for (int i = 0; i < 50; i++) {
                assertThat(order.get(i)).isEqualTo(i);
            }
            assertThat(threads.stream().distinct().count()).isEqualTo(1L);
        } finally {
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** 稳定分片哈希混合：相同键稳定映射到同一分片，连续/固定前缀键不会只聚集在单个分片。 */
    @Test
    void shardHashIsStableAndSpreadsFixedPrefixKeys() {
        KeyedShardExecutor executor = new KeyedShardExecutor(8, "hash", 128);
        try {
            java.util.Set<Integer> shards = new java.util.HashSet<Integer>();
            for (int i = 0; i < 100; i++) {
                String key = "service-prefix-fixed-" + i;
                int shard = executor.shardIndex(key);
                assertThat(shard).isEqualTo(executor.shardIndex(key));
                shards.add(shard);
            }
            assertThat(shards.size()).isGreaterThan(1);
        } finally {
            executor.shutdown();
        }
    }

    /** 第一个任务阻塞时，后续同 key 任务进入该分片队列，queueDepth 正确反映 2 个排队任务。 */
    @Test
    void queueDepthTracksQueuedTasksWhileShardIsBusy() throws Exception {
        KeyedShardExecutor executor = new KeyedShardExecutor(1, "depth", 16);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            executor.submit("key", () -> {
                started.countDown();
                release.await(5, TimeUnit.SECONDS);
                return null;
            });
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            executor.submit("key", () -> null);
            executor.submit("key", () -> null);
            assertThat(executor.queueDepth(0)).isEqualTo(2);
            release.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }
}
