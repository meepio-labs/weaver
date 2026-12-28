package com.meepio.middleware.weaver.server.grpc.stream;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.subscription.PushSubscriber;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.server.grpc.mapping.ClientViewProtoMapper;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 单个 {@code Subscribe} 服务端流连接的推送会话（{@link PushSubscriber} 的 gRPC 实现）。
 * <p>
 * 设计目标：
 * <ul>
 *   <li><strong>绝不阻塞推送分发线程</strong>：{@link #offer(ClientServiceSnapshot)} 只做内存入队，
 *       编码与 {@code onNext} 发送全部交给注入的 {@code pushExecutor} 串行执行；</li>
 *   <li><strong>单流串行发送</strong>：gRPC {@link StreamObserver} 不允许并发调用 {@code onNext}，
 *       本类用 {@code draining} 原子标记保证同一时刻最多一个发送任务在运行，
 *       后续到达的快照继续留在队列中，发送任务退出前会再次检查队列并自我调度；</li>
 *   <li><strong>基线激活</strong>：订阅建立时先注册订阅者再抓取基线快照，期间分发的更新
 *       暂存在 {@code pendingBaseline}，{@link #activate(ClientServiceSnapshot)} 时在基线与暂存更新中
 *       挑选版本更新者作为首帧完整快照，避免旧基线覆盖新更新；</li>
 *   <li><strong>慢消费者保护</strong>：有界队列（{@code pushQueueMaxFrames}）溢出时清空积压，
 *       置 {@code needSnapshotPending}，下一轮只发送轻量 {@code need_snapshot=true} 通知帧，
 *       由 SDK 主动走 {@code FetchServiceSnapshot} 拉取完整快照，避免无界内存增长与补丁乱序。</li>
 * </ul>
 * 版本比较口径：同连接内按 {@code (apRev, cpRev)} 比较新旧，仅在 inactive 暂存和溢出帧选择时使用，
 * 不跨连接复用（SDK 切换节点/重连后以新连接首帧快照为基线）。
 */
public final class PushStreamSession implements PushSubscriber {
    /** 订阅者唯一标识（日志与诊断用）。 */
    private final String subscriberId;
    /** 订阅的服务键。 */
    private final ServiceKey serviceKey;
    /** 订阅的集群过滤条件；空串表示全部集群。 */
    private final String clusterFilter;
    /** 下游 gRPC 响应观察者：所有 onNext/onError/onCompleted 都在发送任务中串行调用。 */
    private final StreamObserver<ServicePush> observer;
    /** 订阅注册表：连接终止时必须移除，防止内存泄漏与无效推送。 */
    private final SubscriptionRegistry registry;
    /** 全局配置：队列上限、分片大小、协议版本均来自这里。 */
    private final RegistryConfig config;
    /** 推送发送线程池：编码与 onNext 的阻塞风险隔离在分发线程之外。 */
    private final Executor pushExecutor;
    /** 可选指标注册表；null 表示不采集推送流指标。 */
    private final MetricsRegistry metrics;
    /** 待发送快照队列（有界，元素为不可变快照引用，多订阅者共享同一对象）。 */
    private final Deque<ClientServiceSnapshot> queue = new ArrayDeque<ClientServiceSnapshot>();
    /** 状态锁：保护 active/terminated/queue/needSnapshot 等全部内存状态。 */
    private final Object lock = new Object();
    /** 发送循环重入保护：true 表示已有任务在执行 drain，避免并发 onNext。 */
    private final AtomicBoolean draining = new AtomicBoolean(false);

    /** 是否已完成基线激活；未激活前的 offer 只暂存最新快照。 */
    private boolean active;
    /** 是否已终止（客户端取消、发送异常或服务端主动关闭）；终止后 offer 幂等忽略。 */
    private boolean terminated;
    /** 激活前暂存的最新快照：用于与基线比版本，防止旧基线覆盖新变更。 */
    private ClientServiceSnapshot pendingBaseline;
    /** 队列溢出时保留的最新快照：用于生成 needSnapshot 帧的版本与摘要。 */
    private ClientServiceSnapshot overflowSnapshot;
    /** true 表示积压已因队列溢出被丢弃，下一轮必须先发送 need_snapshot=true 通知帧。 */
    private boolean needSnapshotPending;

    /**
     * 构造推送会话（尚未激活，必须由调用方完成 {@link #activate(ClientServiceSnapshot)}）。
     *
     * @param subscriberId 订阅者唯一标识
     * @param serviceKey   订阅的服务键
     * @param observer     下游响应观察者
     * @param registry     订阅注册表
     * @param config       全局配置
     * @param pushExecutor 推送发送线程池（不能为空）
     */
    public PushStreamSession(String subscriberId, ServiceKey serviceKey, StreamObserver<ServicePush> observer,
                             SubscriptionRegistry registry, RegistryConfig config, Executor pushExecutor) {
        this(subscriberId, serviceKey, "", observer, registry, config, pushExecutor, null);
    }

    /**
     * 构造带指标注册表的推送流会话。
     *
     * @param subscriberId 订阅者唯一标识
     * @param serviceKey   订阅的服务键
     * @param observer     下游响应观察者
     * @param registry     订阅注册表
     * @param config       全局配置
     * @param pushExecutor 推送发送线程池（不能为空）
     * @param metrics      节点级指标注册表，可为 null
     */
    public PushStreamSession(String subscriberId, ServiceKey serviceKey, StreamObserver<ServicePush> observer,
                             SubscriptionRegistry registry, RegistryConfig config, Executor pushExecutor,
                             MetricsRegistry metrics) {
        this(subscriberId, serviceKey, "", observer, registry, config, pushExecutor, metrics);
    }

    /**
     * 构造带集群过滤条件的推送流会话。
     *
     * @param subscriberId  订阅者唯一标识
     * @param serviceKey    订阅的服务键
     * @param clusterFilter 集群过滤条件，null/空串表示全部集群
     * @param observer      下游响应观察者
     * @param registry      订阅注册表
     * @param config        全局配置
     * @param pushExecutor  推送发送线程池（不能为空）
     * @param metrics       节点级指标注册表，可为 null
     */
    public PushStreamSession(String subscriberId, ServiceKey serviceKey, String clusterFilter,
                             StreamObserver<ServicePush> observer, SubscriptionRegistry registry,
                             RegistryConfig config, Executor pushExecutor, MetricsRegistry metrics) {
        this.subscriberId = Objects.requireNonNull(subscriberId, "subscriberId");
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.clusterFilter = clusterFilter == null ? "" : clusterFilter;
        this.observer = Objects.requireNonNull(observer, "observer");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.config = Objects.requireNonNull(config, "config");
        this.pushExecutor = Objects.requireNonNull(pushExecutor, "pushExecutor");
        this.metrics = metrics;
    }

    /** @return 订阅者唯一标识 */
    @Override
    public String subscriberId() {
        return subscriberId;
    }

    /** @return 订阅的服务键 */
    @Override
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 订阅的集群过滤条件，空串表示全部集群 */
    @Override
    public String clusterFilter() {
        return clusterFilter;
    }

    /**
     * 接收分发引擎送来的完整服务快照（非阻塞）。
     * <p>
     * 分支语义：
     * <ul>
     *   <li>已终止：直接忽略，保证连接关闭后的迟到推送无副作用；</li>
     *   <li>未激活：仅保留版本最新的快照到 {@code pendingBaseline}，等 {@link #activate} 决策；</li>
     *   <li>已处于 needSnapshot 状态：只更新 overflowSnapshot 的最新版本，不重新入队；</li>
     *   <li>队列已满：清空积压并切换为 needSnapshot 通知模式；</li>
     *   <li>正常：入队并触发（或复用）发送循环。</li>
     * </ul>
     *
     * @param snapshot 最新完整服务快照（不可变）
     */
    @Override
    public void offer(ClientServiceSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        boolean schedule = false;
        synchronized (lock) {
            if (terminated) {
                return;
            }
            if (!active) {
                // 基线尚未激活：分发线程送来的更新先暂存，激活时与基线比较版本取新。
                if (pendingBaseline == null || isNewer(snapshot, pendingBaseline)) {
                    pendingBaseline = snapshot;
                }
                return;
            }
            if (needSnapshotPending) {
                // 已经决定走快照补齐：只需保持最新版本信息，等待下一轮发 need_snapshot 帧。
                if (overflowSnapshot == null || isNewer(snapshot, overflowSnapshot)) {
                    overflowSnapshot = snapshot;
                }
                return;
            }
            if (queue.size() >= config.pushQueueMaxFrames()) {
                // 慢消费者保护：丢弃全部积压（完整快照间无依赖），切换为 need_snapshot 通知模式。
                queue.clear();
                needSnapshotPending = true;
                overflowSnapshot = snapshot;
                if (metrics != null) {
                    // 队列溢出触发 need_snapshot 降级通知，独立计入降级指标。
                    metrics.increment(MetricNames.PUSH_NEED_SNAPSHOT_TOTAL);
                }
            } else {
                queue.addLast(snapshot);
            }
            schedule = true;
        }
        if (schedule) {
            scheduleDrain();
        }
    }

    /**
     * 激活会话并确定首帧基线：在调用方传入的基线与激活前暂存的最新更新中取版本较新者，
     * 然后入队并启动发送循环。
     *
     * @param baseline 订阅建立时抓取的当前快照（不能为空）
     */
    public void activate(ClientServiceSnapshot baseline) {
        Objects.requireNonNull(baseline, "baseline");
        synchronized (lock) {
            if (terminated || active) {
                return;
            }
            ClientServiceSnapshot chosen = baseline;
            if (pendingBaseline != null && isNewer(pendingBaseline, chosen)) {
                chosen = pendingBaseline;
            }
            pendingBaseline = null;
            active = true;
            queue.addLast(chosen);
        }
        scheduleDrain();
    }

    /**
     * 绑定 gRPC 取消回调：客户端取消订阅流时立即终止会话并从注册表移除。
     * 测试使用的普通 StreamObserver 不是 ServerCallStreamObserver 时静默跳过。
     */
    @SuppressWarnings("unchecked")
    public void attachCancelHandler() {
        if (observer instanceof ServerCallStreamObserver) {
            ((ServerCallStreamObserver<ServicePush>) observer).setOnCancelHandler(new Runnable() {
                @Override
                public void run() {
                    terminate();
                }
            });
        }
    }

    /**
     * 终止会话：幂等标记 terminated、清空积压并从订阅注册表移除。
     * 不主动调用 observer.onCompleted/onError，由触发终止的一方（取消/异常）负责流终结语义。
     */
    public void terminate() {
        synchronized (lock) {
            if (terminated) {
                return;
            }
            terminated = true;
            queue.clear();
            pendingBaseline = null;
            overflowSnapshot = null;
            needSnapshotPending = false;
        }
        registry.remove(this);
    }

    /** @return 是否已终止 */
    public boolean isTerminated() {
        synchronized (lock) {
            return terminated;
        }
    }

    /** @return 是否已完成基线激活 */
    public boolean isActive() {
        synchronized (lock) {
            return active;
        }
    }

    /** @return 当前待发送快照队列长度（测试/监控用） */
    public int queuedSnapshots() {
        synchronized (lock) {
            return queue.size();
        }
    }

    /** @return 当前是否处于 needSnapshot 通知待发送状态（测试用） */
    public boolean isNeedSnapshotPending() {
        synchronized (lock) {
            return needSnapshotPending;
        }
    }

    /**
     * 触发发送循环：通过 {@code draining} CAS 保证同一时刻最多一个 drain 任务在 executor 中运行。
     * 若 executor 拒绝任务（例如服务关闭），直接终止会话，避免订阅者泄漏。
     */
    private void scheduleDrain() {
        if (!draining.compareAndSet(false, true)) {
            return;
        }
        try {
            pushExecutor.execute(new Runnable() {
                @Override
                public void run() {
                    drain();
                }
            });
        } catch (RuntimeException rejected) {
            // 线程池已关闭/拒绝任务：放弃本次发送并清理订阅关系。
            draining.set(false);
            terminate();
        }
    }

    /**
     * 发送循环：循环取出下一个待发工作项直到队列空。
     * 退出时释放 draining 标记，并再次检查是否有并发新入队的工作项，若有则自我调度。
     */
    private void drain() {
        try {
            while (true) {
                Work work = pollWork();
                if (work == null) {
                    return;
                }
                if (!send(work)) {
                    return;
                }
            }
        } finally {
            draining.set(false);
            if (!isTerminated() && hasPendingWork()) {
                scheduleDrain();
            }
        }
    }

    /**
     * 在锁内取出下一个工作项：needSnapshot 通知优先于普通快照（积压已被清空，两者互斥）。
     * 无工作时返回 null，drain 循环据此退出。
     */
    private Work pollWork() {
        synchronized (lock) {
            if (terminated) {
                return null;
            }
            if (needSnapshotPending) {
                needSnapshotPending = false;
                ClientServiceSnapshot latest = overflowSnapshot;
                overflowSnapshot = null;
                long apRev = latest == null ? 0L : latest.apRev();
                long cpRev = latest == null ? 0L : latest.cpRev();
                String digest = latest == null || latest.viewDigest() == null ? "" : latest.viewDigest();
                ServicePush notification = ClientViewProtoMapper.needSnapshotFrame(serviceKey, apRev, cpRev,
                        digest, config.protocolVersion());
                return Work.notification(notification);
            }
            ClientServiceSnapshot next = queue.pollFirst();
            return next == null ? null : Work.snapshot(next);
        }
    }

    /**
     * 执行一次发送：快照按分片编码为若干 {@link ServicePush} 帧顺序 onNext；通知帧只发一帧。
     * 任何发送异常都视为下游连接失效：终止会话并尽力通知 onError，返回 false 结束 drain。
     */
    private boolean send(Work work) {
        try {
            if (work.notification != null) {
                observer.onNext(work.notification);
            } else {
                List<ServicePush> frames = ClientViewProtoMapper.toPushFrames(work.snapshot,
                        config.snapshotChunkBytes(), config.protocolVersion());
                for (ServicePush frame : frames) {
                    observer.onNext(frame);
                }
            }
            return true;
        } catch (RuntimeException sendFailure) {
            terminate();
            try {
                observer.onError(Status.UNAVAILABLE
                        .withDescription("push send failed")
                        .asRuntimeException());
            } catch (RuntimeException ignored) {
                // 下游流可能已关闭，重复 onError 会抛异常，这里静默忽略保证发送线程干净退出。
            }
            return false;
        }
    }

    /** 是否存在待发送工作（快照队列非空或需发送 needSnapshot 通知）。 */
    private boolean hasPendingWork() {
        synchronized (lock) {
            return !terminated && (needSnapshotPending || !queue.isEmpty());
        }
    }

    /**
     * 判断 candidate 是否比 current 更新：先比 apRev，再比 cpRev。
     * 仅在连接内比较；相同版本视为不更新，保持先到者。
     */
    private static boolean isNewer(ClientServiceSnapshot candidate, ClientServiceSnapshot current) {
        if (candidate.apRev() != current.apRev()) {
            return candidate.apRev() > current.apRev();
        }
        return candidate.cpRev() > current.cpRev();
    }

    /** 发送循环的工作项：要么是完整快照（待编码分片），要么是已构造好的 needSnapshot 通知帧。 */
    private static final class Work {
        /** 待编码发送的完整快照；与 notification 互斥。 */
        final ClientServiceSnapshot snapshot;
        /** 已构造好的轻量通知帧；与 snapshot 互斥。 */
        final ServicePush notification;

        private Work(ClientServiceSnapshot snapshot, ServicePush notification) {
            this.snapshot = snapshot;
            this.notification = notification;
        }

        static Work snapshot(ClientServiceSnapshot snapshot) {
            return new Work(snapshot, null);
        }

        static Work notification(ServicePush notification) {
            return new Work(null, notification);
        }
    }
}
