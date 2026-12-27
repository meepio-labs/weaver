package com.meepio.middleware.weaver.sdk.disk;

import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.support.SdkThreadFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * SDK 磁盘快照异步写入器：把在线收到的完整快照 “最终一致” 地持久化到本地磁盘缓存。
 *
 * <p>设计约束（与设计基线 §10.4 对齐）：</p>
 * <ul>
 *   <li><b>绝不阻塞在线链路</b>：{@link #submit(ServiceViewSnapshot)} 只做内存 map 更新与非阻塞提交，
 *       真正的序列化、校验和计算、fsync 与原子 rename 全部在独立的单线程守护线程
 *       {@code weaver-sdk-disk-cache} 上执行，不会占用 gRPC 回调线程、推送流锁或业务监听器线程；</li>
 *   <li><b>按服务合并（coalescing）</b>：同一服务短时间内连续到达多个版本时，map 只保留最新版本，
 *       写线程取走快照后即使期间又有新版本提交，也只会为下一次写保留最新值，避免写放大；</li>
 *   <li><b>只写在线快照</b>：stale（磁盘加载）快照直接忽略，避免陈旧数据刷新 TTL 长期驻留；</li>
 *   <li><b>单线程串行写</b>：磁盘写入、目录索引与容量淘汰都在同一线程执行，天然避免并发写同一文件
 *       与预算竞争，不需要额外加锁；</li>
 *   <li><b>关闭后静默丢弃</b>：{@link #close()} 幂等，关闭后提交的快照不会再被写入。</li>
 * </ul>
 *
 * <p>线程模型：构造时创建一个单线程 {@link ExecutorService}，使用 {@link SdkThreadFactory} 生成
 * 守护线程；写线程空闲后由 JVM 复用，不在写任务里做任何 sleep 或等待。</p>
 */
public final class DiskSnapshotWriter {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DiskSnapshotWriter.class);
    /** 关闭时等待在途/待写快照落盘的最长时间（毫秒）：超时后强制中断，避免拖住客户端关闭。 */
    private static final long CLOSE_FLUSH_TIMEOUT_MS = 1_000L;

    /** 底层磁盘存储：负责格式编码、校验和、原子写与容量淘汰。 */
    private final DiskSnapshotStore store;
    /** 当前客户端协议版本：写入缓存文件头，加载时用于兼容性校验。 */
    private final int protocolVersion;
    /** 专用写线程执行器：单线程串行落盘，守护线程。 */
    private final ExecutorService executor;
    /**
     * 待写快照合并表：服务内部键 -> 最新待持久化在线快照。
     *
     * <p>使用 {@link ConcurrentHashMap}：{@code submit} 可在任意线程并发调用，写线程只做条件删除，
     * 不持有任何业务锁。</p>
     */
    private final ConcurrentMap<String, ServiceViewSnapshot> pending =
            new ConcurrentHashMap<String, ServiceViewSnapshot>();
    /** 是否已有写线程任务在排空 pending 队列：保证同一时刻最多只有一个排空循环在运行。 */
    private final AtomicBoolean drainScheduled = new AtomicBoolean(false);
    /** 是否已关闭。 */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * 构造异步写入器并创建专用单线程执行器。
     *
     * @param store           磁盘快照存储，不能为空
     * @param protocolVersion 协议版本，必须为正数
     */
    public DiskSnapshotWriter(DiskSnapshotStore store, int protocolVersion) {
        if (store == null) {
            throw new IllegalArgumentException("store must not be null");
        }
        if (protocolVersion <= 0) {
            throw new IllegalArgumentException("protocolVersion must be positive");
        }
        this.store = store;
        this.protocolVersion = protocolVersion;
        this.executor = Executors.newSingleThreadExecutor(new SdkThreadFactory("weaver-sdk-disk-cache"));
    }

    /**
     * 提交一份在线快照等待异步落盘（非阻塞、线程安全、同服务合并）。
     *
     * <p>局部流程：关闭/空/stale 校验 -> 以服务内部键写入或覆盖 pending 最新值 ->
     * 若当前没有排空任务则 CAS 获取调度权并提交一个排空任务；执行器已关闭或拒绝时仅回退调度标记。</p>
     *
     * @param snapshot 在线快照；null 或 stale 时静默忽略，不抛异常影响推送链路
     */
    public void submit(ServiceViewSnapshot snapshot) {
        if (closed.get() || snapshot == null || snapshot.isStale()) {
            // 安全红线与关闭语义：stale 不落盘，关闭后不再产生磁盘 IO。
            return;
        }
        String serviceKeyId = SdkKeys.serviceKeyId(snapshot.serviceKey());
        pending.put(serviceKeyId, snapshot);
        if (closed.get()) {
            // 封堵与 close() 的竞态：若 put 期间已关闭，主动撤回该条目，避免关闭后残留引用。
            pending.remove(serviceKeyId, snapshot);
            return;
        }
        scheduleDrain();
    }

    /**
     * 尝试调度一个排空任务：仅当没有排空任务在运行时提交，避免每个快照都创建一个任务。
     */
    private void scheduleDrain() {
        if (!drainScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.execute(new Runnable() {
                @Override
                public void run() {
                    drain();
                }
            });
        } catch (RejectedExecutionException rejected) {
            // 执行器已关闭（并发 close）：释放调度权，后续 submit 由 closed 标记拦截。
            drainScheduled.set(false);
        }
    }

    /**
     * 排空循环（仅在单线程写执行器运行）：反复取出一份待写快照并落盘，直到 pending 为空
     * 且释放调度权后仍无新提交。
     *
     * <p>并发要点：{@code submit} 可能在任意时刻覆盖某个 key 或新增 key。这里使用
     * {@code pending.remove(key, expected)} 仅当值仍为取出的实例时才删除并写入，
     * 若期间已被更新版本覆盖则跳过本次写入，下一轮直接取到更新版本，保证最终落盘的是最新版本。</p>
     */
    private void drain() {
        for (;;) {
            Map.Entry<String, ServiceViewSnapshot> next = firstPending();
            if (next == null) {
                // 先释放调度权再二次检查，封堵 “submit 看到已被调度而未重新提交” 的竞态窗口。
                drainScheduled.set(false);
                if (pending.isEmpty() || closed.get()) {
                    return;
                }
                if (!drainScheduled.compareAndSet(false, true)) {
                    // 已有新的排空任务被调度，本次退出即可，避免双任务并行写。
                    return;
                }
                continue;
            }
            if (pending.remove(next.getKey(), next.getValue())) {
                try {
                    store.write(next.getValue(), protocolVersion);
                } catch (RuntimeException failure) {
                    // 单次落盘异常不影响后续服务写入与在线链路，记录日志即可。
                    LOGGER.warn("persist disk snapshot failed: {}", failure.getMessage());
                }
            }
        }
    }

    /**
     * 取 pending 中任意一个条目；没有条目时返回 null。
     *
     * <p>不保证 FIFO，因为同一服务只会保留最新值，不同服务质量等价。</p>
     *
     * @return 待写条目或 null
     */
    private Map.Entry<String, ServiceViewSnapshot> firstPending() {
        for (Map.Entry<String, ServiceViewSnapshot> entry : pending.entrySet()) {
            return entry;
        }
        return null;
    }

    /**
     * 关闭写入器：拒绝新提交，等待已提交的待写快照在有限时间内落盘，超时后强制停止写线程。幂等。
     *
     * <p>局部流程：置关闭标记（后续 {@link #submit} 直接忽略）-> 调用 {@code shutdown()} 允许已经排队的
     * 排空任务把 pending 写完 -> 最多等待 {@link #CLOSE_FLUSH_TIMEOUT_MS} -> 超时则 {@code shutdownNow()}
     * 打断在途写 -> 清理剩余 pending。</p>
     *
     * <p>有限等待的取舍：刚收到快照就关闭客户端的场景尽量不丢最新缓存；同时避免磁盘故障拖住进程关闭。
     * 被打断的临时文件由 {@link DiskSnapshotStore} 在失败路径清理，正式文件因原子 rename 语义不会半写。</p>
     */
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(CLOSE_FLUSH_TIMEOUT_MS, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
        pending.clear();
    }

    /** @return 是否已关闭 */
    public boolean isClosed() {
        return closed.get();
    }
}
