package com.meepio.middleware.weaver.runtime.executor;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 按 key 固定分片的串行执行器。
 *
 * <p>设计语义（§20.2）：同一个 key 永远映射到同一个单线程分片，分片内任务 FIFO 串行执行，
 * 因此同一服务的 AP 状态变更天然无并发竞争，不需要在状态对象上加细粒度锁；不同 key（服务）之间
 * 分布到不同分片并行执行，互不阻塞。</p>
 *
 * <p>红线：分片线程内禁止阻塞调用（RPC、磁盘 IO、sleep、同步等待 Future），否则同分片上的
 * 其他服务全部排队。分片队列使用有界 {@link LinkedBlockingQueue} + {@link AbortPolicy}，
 * 队列满时直接抛出拒绝异常，由调用方按背压/降级策略处理，绝不阻塞提交线程。</p>
 */
public final class KeyedShardExecutor {
    /** 分片执行器数组，下标即分片号；每个元素内部只有一个工作线程。 */
    private final ExecutorService[] shards;
    /** 每个分片的当前排队任务数（含正在执行的任务），用于队列深度指标。 */
    private final AtomicCounter[] queueDepths;

    /**
     * 创建分片执行器。
     *
     * @param shardCount    分片数量，必须为正数；建议为 CPU 核数或 2 的幂
     * @param threadPrefix  线程名前缀，实际线程名为 {@code prefix-shard-i-j}
     * @param queueCapacity 每个分片的有界队列容量，必须为正数
     */
    public KeyedShardExecutor(int shardCount, String threadPrefix, int queueCapacity) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        this.shards = new ExecutorService[shardCount];
        this.queueDepths = new AtomicCounter[shardCount];
        for (int i = 0; i < shardCount; i++) {
            final AtomicCounter depth = new AtomicCounter();
            queueDepths[i] = depth;
            // 每个分片固定 1 个核心/最大线程 + 无超时的有界 FIFO 队列，保证单线程串行。
            ThreadPoolExecutor executor = new ThreadPoolExecutor(
                    1, 1, 0L, TimeUnit.MILLISECONDS,
                    new LinkedBlockingQueue<Runnable>(queueCapacity),
                    new NamedThreadFactory(threadPrefix + "-shard-" + i, true),
                    new ThreadPoolExecutor.AbortPolicy());
            // 包装一层以在提交/执行前后维护队列深度计数，不改变执行语义。
            shards[i] = new DepthTrackingExecutor(executor, depth);
        }
    }

    /** @return 分片总数 */
    public int shardCount() {
        return shards.length;
    }

    /**
     * 计算 key 所属分片号。
     *
     * @param key 分片 key（通常是 ServiceKey），不能为空
     * @return 分片下标 [0, shardCount)
     */
    public int shardIndex(Object key) {
        Objects.requireNonNull(key, "key");
        // 先做稳定位混合再取模：避免固定前缀/连续键的低位聚集导致分片热点；floorMod 保证非负下标。
        return Math.floorMod(ShardHash.mix(key.hashCode()), shards.length);
    }

    /**
     * 提交带返回值任务到 key 对应分片，按提交顺序串行执行。
     *
     * @param key  分片 key
     * @param task 任务
     * @param <T>  返回值类型
     * @return Future；分片队列满时 submit 可能直接抛出拒绝异常
     */
    public <T> Future<T> submit(Object key, Callable<T> task) {
        return shards[shardIndex(key)].submit(task);
    }

    /**
     * 提交无返回值任务到 key 对应分片。
     *
     * @param key  分片 key
     * @param task 任务
     * @return Future；队列满时可能抛出拒绝异常
     */
    public Future<?> submit(Object key, Runnable task) {
        return shards[shardIndex(key)].submit(task);
    }

    /**
     * 查询分片当前排队深度。
     *
     * @param shardIndex 分片下标
     * @return 排队任务数（含执行中任务）
     */
    public int queueDepth(int shardIndex) {
        return queueDepths[shardIndex].value();
    }

    /** 优雅关闭全部分片：已提交任务继续执行，之后提交被拒绝。 */
    public void shutdown() {
        for (ExecutorService shard : shards) {
            shard.shutdown();
        }
    }

    /** 立即关闭全部分片并尝试中断正在执行的任务，返回未执行任务。 */
    public void shutdownNow() {
        for (ExecutorService shard : shards) {
            shard.shutdownNow();
        }
    }

    /**
     * 等待全部分片终止。
     *
     * @param timeout 总超时时间
     * @param unit    时间单位
     * @return 所有分片均在超时前终止返回 true；任一超时或未终止返回 false
     * @throws InterruptedException 等待期间线程被中断
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        // 使用单调 nanoTime 计算整体截止时间（运行时等待语义，不属于领域时钟逻辑）。
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        boolean all = true;
        for (ExecutorService shard : shards) {
            // 每个分片只等待剩余配额，避免 N 个分片串行等待累加超时。
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                // 超时：用当前分片是否已终止 + 之前分片结果共同判定。
                return shard.isTerminated() && all;
            }
            all &= shard.awaitTermination(remaining, TimeUnit.NANOSECONDS);
        }
        return all;
    }

    /** 轻量原子计数包装，用于记录分片队列深度。 */
    private static final class AtomicCounter {
        /** 高并发读写计数，避免单独引入额外依赖。 */
        private final java.util.concurrent.atomic.AtomicInteger value = new java.util.concurrent.atomic.AtomicInteger();

        /** 计数 +1（任务入队）。 */
        void inc() {
            value.incrementAndGet();
        }

        /** 计数 -1（任务开始执行或入队失败回滚）。 */
        void dec() {
            value.decrementAndGet();
        }

        /** @return 当前计数 */
        int value() {
            return value.get();
        }
    }

    /**
     * 深度跟踪执行器代理：在任务入队时 inc、任务开始执行前 dec；
     * 若入队被拒（队列满/已关闭）则在异常路径回滚计数后重新抛出。
     */
    private static final class DepthTrackingExecutor extends java.util.concurrent.AbstractExecutorService {
        /** 真实的单线程 ThreadPoolExecutor。 */
        private final ExecutorService delegate;
        /** 所属分片的深度计数器。 */
        private final AtomicCounter depth;

        DepthTrackingExecutor(ExecutorService delegate, AtomicCounter depth) {
            this.delegate = delegate;
            this.depth = depth;
        }

        @Override
        public void execute(Runnable command) {
            // 先计入排队深度，保证提交后即可观测到队列增长。
            depth.inc();
            try {
                delegate.execute(new Runnable() {
                    @Override
                    public void run() {
                        // 任务真正开始执行时出队，深度减少。
                        depth.dec();
                        command.run();
                    }
                });
            } catch (RuntimeException e) {
                // 队列满触发 AbortPolicy 等异常：回滚深度计数，异常继续上抛由调用方处理。
                depth.dec();
                throw e;
            }
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public java.util.List<Runnable> shutdownNow() {
            return delegate.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return delegate.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }
    }
}
