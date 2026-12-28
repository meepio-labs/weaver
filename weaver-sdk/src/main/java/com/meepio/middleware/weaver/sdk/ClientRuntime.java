package com.meepio.middleware.weaver.sdk;

import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.cp.CpControlManager;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotStats;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotStore;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotWriter;
import com.meepio.middleware.weaver.sdk.registration.RegistrationManager;
import com.meepio.middleware.weaver.sdk.session.SessionManager;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionManager;
import com.meepio.middleware.weaver.sdk.support.SdkThreadFactory;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * SDK 运行时装配中心：统一创建并持有后台线程池、会话管理器、注册管理器、订阅管理器与视图缓存。
 *
 * <p>设计目的：</p>
 * <ul>
 *   <li>把线程资源与组件依赖集中在唯一入口，避免 {@link WeaverClient} 里散落线程创建逻辑；</li>
 *   <li>所有后台线程使用 {@link SdkThreadFactory} 命名且为守护线程，便于排障和避免阻塞 JVM 退出；</li>
 *   <li>关闭时按 “会话 -> 订阅 -> 线程池” 的固定顺序释放资源，保证先发送 Close 帧、
 *       再取消流与定时任务，避免关闭过程中出现重连或迟到的快照应用。</li>
 * </ul>
 *
 * <p>线程模型：</p>
 * <ul>
 *   <li>{@code weaver-sdk-timer}：3 线程定时调度池，承载心跳、重连退避、订阅流重建与快照拉取重试；
 *       启用 {@code removeOnCancelPolicy}，取消的任务不会堆积到原定触发时间；</li>
 *   <li>{@code weaver-sdk-worker}：2 线程固定工作池，承载首次连接后的异步任务、
 *       心跳缺失补注册以及订阅侧异步完整快照拉取；</li>
 *   <li>{@code weaver-sdk-callback}：单线程执行器，串行投递业务监听器回调，
 *       保证同一服务视图通知有序且不占用 gRPC 回调线程。</li>
 * </ul>
 *
 * <p>生命周期：一个 {@code ClientRuntime} 与一个 {@link WeaverClient} 一一对应，不可重复启动；
 * 关闭幂等，关闭后所有后台任务被 {@code shutdownNow} 清理。</p>
 */
final class ClientRuntime {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClientRuntime.class);
    /** SDK 选项（不可变）。 */
    private final SdkOptions options;
    /** 定时调度器：心跳、重连退避、流重建与快照拉取重试。 */
    private final ScheduledExecutorService scheduler;
    /** 工作线程池：补注册与异步完整快照拉取。 */
    private final ExecutorService worker;
    /** 单线程回调执行器：串行投递业务监听器通知。 */
    private final ExecutorService callbackExecutor;
    /** 客户端共享视图缓存。 */
    private final ServiceViewCache cache;
    /** 会话管理器：持有 OpenSession 流与请求应答关联。 */
    private final SessionManager sessionManager;
    /** 注册管理器：批量注册/注销与心跳缺失补注册。 */
    private final RegistrationManager registrationManager;
    /** CP 控制管理器：CP 持久实例写入/删除（复用当前会话连接，不参与心跳跟踪）。 */
    private final CpControlManager cpControlManager;
    /** 订阅管理器：按服务共享推送流并维护监听器。 */
    private final SubscriptionManager subscriptionManager;
    /** 磁盘快照存储：localSnapshotDir 为空（默认关闭）时为 null。 */
    private final DiskSnapshotStore diskSnapshotStore;
    /** 磁盘快照异步写入器：磁盘缓存开启时非空。 */
    private final DiskSnapshotWriter diskSnapshotWriter;
    /** 是否已关闭，保证关闭流程只执行一次。 */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * 创建运行时并完成组件装配。
     *
     * <p>装配顺序：线程池 -> 缓存 -> 会话管理器 -> 注册管理器（挂为会话监听器）->
     * 订阅管理器（构造时自行挂为会话监听器）。构造过程不发起任何网络连接。</p>
     *
     * @param options        SDK 选项，不能为空
     * @param channelFactory 通道工厂，不能为空
     */
    ClientRuntime(SdkOptions options, ChannelFactory channelFactory) {
        this.options = Objects.requireNonNull(options, "options");
        Objects.requireNonNull(channelFactory, "channelFactory");
        this.scheduler = createScheduler();
        this.worker = Executors.newFixedThreadPool(2, new SdkThreadFactory("weaver-sdk-worker"));
        ThreadFactory callbackThreadFactory = new SdkThreadFactory("weaver-sdk-callback");
        this.callbackExecutor = Executors.newSingleThreadExecutor(callbackThreadFactory);
        this.cache = new ServiceViewCache();
        // 磁盘缓存默认关闭：只有配置了 localSnapshotDir 才初始化存储与异步写入器。
        this.diskSnapshotStore = createDiskSnapshotStore(options);
        // 冷启动兜底：仅当业务显式 allowStaleOnStartup=true 时才加载磁盘视图进入内存缓存，
        // 加载后的视图固定为 stale，不参与在线版本比较，等待首帧在线快照覆盖。
        if (this.diskSnapshotStore != null && options.allowStaleOnStartup()) {
            try {
                this.diskSnapshotStore.loadInto(this.cache, options.protocolVersion());
            } catch (RuntimeException failure) {
                // 磁盘缓存永远只是兜底，任何加载异常都不能阻塞客户端启动。
                LOGGER.warn("load disk snapshot cache failed, continue without stale views: {}",
                        failure.getMessage());
            }
        }
        this.diskSnapshotWriter = this.diskSnapshotStore == null ? null
                : new DiskSnapshotWriter(this.diskSnapshotStore, options.protocolVersion());
        this.sessionManager = new SessionManager(options, channelFactory, scheduler, worker);
        this.registrationManager = new RegistrationManager(sessionManager, worker);
        this.cpControlManager = new CpControlManager(options, sessionManager);
        // 注册管理器参与会话事件：心跳回执缺失实例时触发异步补注册。
        this.sessionManager.addListener(registrationManager);
        // 订阅管理器在构造器内自行注册为会话监听器，负责重连清缓存与重建全部订阅流。
        this.subscriptionManager = new SubscriptionManager(options, sessionManager, cache, scheduler, worker,
                callbackExecutor, diskSnapshotStore, diskSnapshotWriter);
    }

    /**
     * 按配置创建磁盘快照存储；未配置目录或路径非法时返回 null（磁盘缓存关闭）。
     *
     * <p>局部流程：读取 {@code localSnapshotDir} -> 为空直接返回 -> {@link Paths#get} 解析路径
     * （非法路径异常被吞掉并记录告警，不影响客户端启动）-> 构造存储对象（构造本身不执行磁盘 IO）。</p>
     *
     * @param options SDK 选项
     * @return 磁盘快照存储；磁盘缓存关闭或配置非法时为 null
     */
    private static DiskSnapshotStore createDiskSnapshotStore(SdkOptions options) {
        String directory = options.localSnapshotDir();
        if (directory == null) {
            return null;
        }
        try {
            Path path = Paths.get(directory);
            return new DiskSnapshotStore(path, options.maxCacheBytes(), options.maxServices(),
                    options.cacheTtlMs(), SystemClock.INSTANCE);
        } catch (IllegalArgumentException failure) {
            LOGGER.warn("invalid disk snapshot cache config, disable disk cache: {}", failure.getMessage());
            return null;
        }
    }

    /**
     * 创建定时调度器：核心线程数 3，命名守护线程，取消任务立即从队列移除。
     *
     * @return 定时调度器
     */
    private static ScheduledExecutorService createScheduler() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(3,
                new SdkThreadFactory("weaver-sdk-timer"));
        // 取消的重连/退避任务立即移出队列，避免长时间运行后堆积无效任务。
        executor.setRemoveOnCancelPolicy(true);
        // 调度线程空闲超时后回收，减少空闲客户端的线程占用（核心线程仍可复用）。
        executor.setKeepAliveTime(60L, TimeUnit.SECONDS);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    /**
     * 启动会话：同步轮询 endpoints 建连并完成 Hello 握手。
     *
     * @throws IllegalStateException 运行时已关闭时
     */
    void start() {
        if (closed.get()) {
            throw new IllegalStateException("client is closed");
        }
        sessionManager.start();
    }

    /**
     * 关闭运行时：固定顺序释放资源。幂等。
     *
     * <p>关闭顺序：</p>
     * <ol>
     *   <li>{@link SessionManager#close()}：发送 Close 帧（服务端按 CLIENT_CLOSE 立即删除临时实例）、
     *       停止心跳与重连，并唤醒在途请求；</li>
     *   <li>{@link SubscriptionManager#close()}：移除会话监听、关闭全部订阅流、清空视图缓存；</li>
     *   <li>关闭定时器、工作池与回调执行器（{@code shutdownNow}），清理未执行任务。</li>
     * </ol>
     */
    void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // 先关闭会话：保证发送 Close 帧后不再有新推送/新快照进入缓存。
        try {
            sessionManager.close();
        } catch (RuntimeException ignored) {
            // 关闭流程尽力而为，继续释放其它资源。
        }
        try {
            subscriptionManager.close();
        } catch (RuntimeException ignored) {
            // 同上。
        }
        // 磁盘写入器在订阅关闭之后再关闭：确保关闭过程中不再接受新的落盘提交。
        if (diskSnapshotWriter != null) {
            try {
                diskSnapshotWriter.close();
            } catch (RuntimeException ignored) {
                // 关闭流程尽力而为。
            }
        }
        scheduler.shutdownNow();
        worker.shutdownNow();
        callbackExecutor.shutdownNow();
    }

    /** @return 是否已关闭 */
    boolean isClosed() {
        return closed.get();
    }

    /** @return SDK 选项 */
    SdkOptions options() {
        return options;
    }

    /** @return 会话管理器 */
    SessionManager sessionManager() {
        return sessionManager;
    }

    /** @return 注册管理器 */
    RegistrationManager registrationManager() {
        return registrationManager;
    }

    /** @return 订阅管理器 */
    SubscriptionManager subscriptionManager() {
        return subscriptionManager;
    }

    /** @return CP 控制管理器 */
    CpControlManager cpControlManager() {
        return cpControlManager;
    }

    /** @return 视图缓存 */
    ServiceViewCache cache() {
        return cache;
    }

    /** @return 磁盘缓存统计；未启用磁盘缓存时返回全零统计 */
    DiskSnapshotStats diskCacheStats() {
        return diskSnapshotStore == null ? DiskSnapshotStats.empty() : diskSnapshotStore.stats();
    }
}
