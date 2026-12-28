package com.meepio.middleware.weaver.sdk;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.cp.CpWriteAck;
import com.meepio.middleware.weaver.sdk.cp.PersistentInstanceRegistration;
import com.meepio.middleware.weaver.sdk.disk.DiskSnapshotStats;
import com.meepio.middleware.weaver.sdk.subscription.ServiceViewListener;
import com.meepio.middleware.weaver.sdk.subscription.SubscriptionHandle;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.transport.ChannelFactory;
import com.meepio.middleware.weaver.sdk.transport.NettyChannelFactory;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;

import java.util.List;
import java.util.Objects;

/**
 * Weaver 注册中心客户端对外统一入口（普通 Java，JDK 8+）。
 *
 * <p>职责边界：</p>
 * <ul>
 *   <li>构造阶段只校验参数、装配运行时，不发起网络连接；</li>
 *   <li>{@link #start()} 同步连接一个可用接入节点并完成 OpenSession / Hello 握手，
 *       所有端点失败时抛出 {@code UNAVAILABLE}；</li>
 *   <li>注册/注销实例：委托 {@code RegistrationManager}，按服务端最大批次自动拆批并返回逐实例回执；</li>
 *   <li>CP 持久实例：{@link #putPersistentInstance} / {@link #deletePersistentInstance} 通过 CP 控制面
 *       写接口创建、更新或删除持久实例；持久实例不随会话关闭自动删除，需显式删除或由服务端探测/运维清理；</li>
 *   <li>订阅服务视图：委托 {@code SubscriptionManager}，同一服务多监听器共享一条推送流；</li>
 *   <li>同步拉取完整快照：用于诊断或业务主动补齐，阻塞调用线程；</li>
 *   <li>关闭：发送显式 Close 帧并释放全部后台资源，幂等。</li>
 * </ul>
 *
 * <p>线程安全：所有公开方法线程安全；但 {@link #start()} 为同步阻塞操作，建议应用启动阶段调用一次。
 * {@code subscribe} 允许在 {@link #start()} 之前调用，监听器会等待会话建立后的首帧基线。</p>
 *
 * <p>版本语义提醒：返回的 {@link ServiceViewSnapshot} 版本二元组 {@code (apRev, cpRev)}
 * 只在当前接入节点、当前连接内有效；SDK 重连后会清空缓存并以新连接首帧快照重建基线，
 * 业务不得跨连接比较保存的版本。</p>
 *
 * <p><b>安全红线（本地磁盘快照缓存）：</b>磁盘缓存默认关闭，配置 {@code localSnapshotDir} 后
 * SDK 会把在线完整快照异步落盘，仅作为控制面完全不可达 / 进程重启时的冷启动兜底。
 * 只有业务显式开启 {@code allowStaleOnStartup=true}，启动阶段才会把磁盘视图加载进内存，
 * 此时 {@link #getServiceView(ServiceKey)} 可能返回 {@code stale=true}、{@code source=DISK} 的陈旧视图；
 * <b>陈旧视图禁止参与服务端版本比较、禁止作为 DELTA 基线，也绝不会通过订阅监听器回调下发。</b>
 * 在线首帧快照到达后会无条件覆盖 stale 视图。</p>
 */
public final class WeaverClient implements AutoCloseable {
    /** SDK 运行时：持有线程池与各子管理器。 */
    private final ClientRuntime runtime;

    /**
     * 使用默认 Netty 通道工厂创建客户端。
     *
     * @param options SDK 选项，不能为空
     */
    public WeaverClient(SdkOptions options) {
        this(options, new NettyChannelFactory());
    }

    /**
     * 使用自定义通道工厂创建客户端（用于测试或自定义传输，如 TLS、代理）。
     *
     * @param options        SDK 选项，不能为空
     * @param channelFactory 通道工厂，不能为空
     */
    public WeaverClient(SdkOptions options, ChannelFactory channelFactory) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(channelFactory, "channelFactory");
        this.runtime = new ClientRuntime(options, channelFactory);
    }

    /**
     * 启动客户端：建立首条会话并完成 Hello 握手。
     *
     * <p>幂等：已启动再次调用直接返回；关闭后调用抛出 {@link IllegalStateException}。
     * 首次连接失败直接抛异常，不自动后台重试（由业务决定）或由业务先注册订阅再启动。</p>
     *
     * @throws IllegalStateException 客户端已关闭时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 所有接入节点连接失败时
     */
    public void start() {
        ensureOpen();
        runtime.start();
    }

    /**
     * 批量注册临时实例。
     *
     * <p>返回列表与入参顺序一致；部分实例非法时由服务端逐条回执（{@code accepted=false}），
     * 合法实例仍会生效。只有被接受的实例会被 SDK 跟踪并在心跳缺失时自动补注册。</p>
     *
     * @param instances 实例列表，不能为空且元素不能为 null
     * @return 逐实例注册回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 列表为空或包含 null 时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 会话未就绪、超时或服务端错误时
     */
    public List<InstanceAck> register(List<InstanceRegistration> instances) {
        ensureOpen();
        return runtime.registrationManager().register(instances);
    }

    /**
     * 批量注销临时实例。
     *
     * <p>只有服务端接受的实例会从 SDK 跟踪表移除；未找到或不属于当前会话的实例返回
     * {@code accepted=false}，不影响同批其它实例。</p>
     *
     * @param keys 实例键列表，不能为空且元素不能为 null
     * @return 逐实例注销回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 列表为空或包含 null 时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 会话未就绪、超时或服务端错误时
     */
    public List<InstanceAck> deregister(List<InstanceKey> keys) {
        ensureOpen();
        return runtime.registrationManager().deregister(keys);
    }

    /**
     * 写入（创建或更新）一个 CP 持久实例（不启用幂等键）。
     *
     * <p>调用前必须先执行 {@link #start()} 建立会话连接；持久实例成功后不会进入 AP 心跳跟踪，
     * 也不会在连接关闭时自动删除。</p>
     *
     * @param instance 持久实例注册请求，不能为空
     * @return CP 写成功回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 参数非法时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck putPersistentInstance(PersistentInstanceRegistration instance) {
        return putPersistentInstance(instance, null);
    }

    /**
     * 写入（创建或更新）一个 CP 持久实例。
     *
     * @param instance       持久实例注册请求，不能为空
     * @param idempotencyKey 幂等键，可为 null/空串（不启用幂等去重）
     * @return CP 写成功回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 参数非法时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck putPersistentInstance(PersistentInstanceRegistration instance, String idempotencyKey) {
        ensureOpen();
        if (instance == null) {
            throw new IllegalArgumentException("instance must not be null");
        }
        return runtime.cpControlManager().putPersistentInstance(instance, idempotencyKey);
    }

    /**
     * 删除一个 CP 持久实例（不启用幂等键）。
     *
     * @param serviceKey Weaver 服务键（三元组均非空）
     * @param host       主机地址，非空
     * @param port       端口，1..65535
     * @return CP 写成功回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 参数非法时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck deletePersistentInstance(ServiceKey serviceKey, String host, int port) {
        return deletePersistentInstance(serviceKey, host, port, null);
    }

    /**
     * 删除一个 CP 持久实例（删除不存在实例时服务端按幂等成功处理）。
     *
     * @param serviceKey     Weaver 服务键（三元组均非空）
     * @param host           主机地址，非空
     * @param port           端口，1..65535
     * @param idempotencyKey 幂等键，可为 null/空串
     * @return CP 写成功回执
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 参数非法时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 未连接、超时、服务端拒绝或 CP 未启用时
     */
    public CpWriteAck deletePersistentInstance(ServiceKey serviceKey, String host, int port, String idempotencyKey) {
        ensureOpen();
        return runtime.cpControlManager().deletePersistentInstance(serviceKey, host, port, idempotencyKey);
    }

    /**
     * 订阅指定服务的视图变化。
     *
     * <p>可在 {@link #start()} 之前调用：监听器先绑定，会话建立并收到首帧快照后开始回调。
     * 同一服务允许多个不同监听器，共享一条服务端推送流；重复注册同一监听器实例会被拒绝。</p>
     *
     * @param serviceKey 服务键（namespace/group/serviceName 均非空；cluster 为实例属性，
     *                   订阅结果包含全部集群实例，调用方按 {@code InstanceView.getCluster()} 路由或过滤）
     * @param listener   视图监听器，不能为空
     * @return 订阅句柄，用于取消订阅和查询状态
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 服务键非法、监听器为空或同一监听器重复订阅时
     */
    public SubscriptionHandle subscribe(ServiceKey serviceKey, ServiceViewListener listener) {
        ensureOpen();
        SdkKeys.validateServiceKey(serviceKey);
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }
        return runtime.subscriptionManager().subscribe(serviceKey, listener);
    }

    /**
     * 读取指定服务当前缓存视图。
     *
     * <p><b>注意：</b>当配置 {@code allowStaleOnStartup=true} 且冷启动加载了磁盘缓存时，
     * 在在线首帧快照到达之前本方法可能返回 {@code stale=true}（{@code source=DISK}）的陈旧视图，
     * 仅可用于控制面不可达时的降级路由，不得当作实时视图或参与版本比较。</p>
     *
     * @param serviceKey 服务键，不能为空
     * @return 当前缓存快照；尚未收到基线、重连清空且无 stale 兜底、或服务不存在时返回 null
     * @throws IllegalArgumentException 服务键非法时
     */
    public ServiceViewSnapshot getServiceView(ServiceKey serviceKey) {
        SdkKeys.validateServiceKey(serviceKey);
        return runtime.subscriptionManager().getServiceView(serviceKey);
    }

    /**
     * 同步拉取指定服务的完整快照并更新本地缓存。
     *
     * <p>阻塞调用线程直到分片接收、SHA-256 校验与解析完成，或超时/失败抛出异常；
     * 禁止在 SDK 监听器回调线程或 gRPC 回调线程中调用。</p>
     *
     * @param serviceKey 服务键（三元组字段均非空）
     * @return 拉取并应用后的当前视图快照
     * @throws IllegalStateException    客户端已关闭时
     * @throws IllegalArgumentException 服务键非法时
     * @throws com.meepio.middleware.weaver.common.error.RegistryException 未连接、超时、连接切换或完整性校验失败时
     */
    public ServiceViewSnapshot fetchServiceSnapshot(ServiceKey serviceKey) {
        ensureOpen();
        SdkKeys.validateServiceKey(serviceKey);
        return runtime.subscriptionManager().fetchServiceSnapshot(serviceKey);
    }

    /** @return 当前是否已建立可用会话 */
    public boolean isReady() {
        return !runtime.isClosed() && runtime.sessionManager().isReady();
    }

    /** @return 当前会话 ID；未连接或恢复失败新建会话后更新，关闭后为 null */
    public String sessionId() {
        return runtime.sessionManager().sessionId();
    }

    /** @return 客户端是否已关闭 */
    public boolean isClosed() {
        return runtime.isClosed();
    }

    /**
     * 查询本地磁盘快照缓存的计数快照。
     *
     * <p>磁盘缓存默认关闭；未配置 {@code localSnapshotDir} 时返回全零统计。
     * 计数器包括读取、写入、损坏文件删除、淘汰删除、stale 视图对外返回次数与最大陈旧年龄，
     * 供接入方桥接外部指标系统（命名口径见 {@link DiskSnapshotStats}）。</p>
     *
     * @return 不可变统计快照，永不为 null
     */
    public DiskSnapshotStats diskCacheStats() {
        return runtime.diskCacheStats();
    }

    /** @return 构造时使用的只读选项 */
    public SdkOptions options() {
        return runtime.options();
    }

    /**
     * 关闭客户端：发送 Close 帧（服务端立即删除临时实例，不进入宽限期）并释放全部后台资源。
     *
     * <p>幂等：重复关闭无副作用；关闭后注册/订阅/拉取等写操作抛出 {@link IllegalStateException}，
     * {@link #getServiceView(ServiceKey)} 返回 null。</p>
     */
    @Override
    public void close() {
        runtime.close();
    }

    /** 关闭状态校验：已关闭则拒绝新的业务操作。 */
    private void ensureOpen() {
        if (runtime.isClosed()) {
            throw new IllegalStateException("client is closed");
        }
    }
}
