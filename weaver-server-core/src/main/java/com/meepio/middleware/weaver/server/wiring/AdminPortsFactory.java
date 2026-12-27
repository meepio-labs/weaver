package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.push.dispatch.PushDispatcher;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterPort;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminPort;
import com.meepio.middleware.weaver.server.admin.health.HealthPort;
import com.meepio.middleware.weaver.server.admin.instance.InstanceQueryPort;
import com.meepio.middleware.weaver.server.admin.metrics.MetricsPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusPort;
import com.meepio.middleware.weaver.server.admin.service.ServiceCatalogPort;
import com.meepio.middleware.weaver.server.admin.session.SessionQueryPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusPort;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import com.meepio.middleware.weaver.server.cluster.ClusterRuntime;
import com.meepio.middleware.weaver.server.cp.CpRuntime;
import com.meepio.middleware.weaver.server.metrics.NodeMetricsCollector;

import java.util.Objects;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * 管理面端口装配工厂：把服务端组合根持有的 AP/CP/推送/集群运行时适配为 {@link AdminPorts}。
 *
 * <p>装配原则：</p>
 * <ul>
 *   <li>服务目录、实例查询、会话、推送、集群概览与指标端口始终装配；</li>
 *   <li>CP 读写端口仅在启用 CP 时装配；未启用时对应路由返回 {@code UNSUPPORTED}（501），
 *       不伪造 CP 空结果；</li>
 *   <li>同步状态与受控同步动作端口仅在启用集群（配置种子、存在 {@link ClusterRuntime}）时装配；
 *       单节点模式不启动 AP 同步调度，对应路由返回 501；</li>
 *   <li>指标端口始终装配并输出节点级共享 {@link MetricsRegistry} 快照（CP/探测等已接入指标）。</li>
 * </ul>
 *
 * <p>本类只做对象装配，不启动任何线程或网络资源；管理 HTTP 生命周期由组合根统一管理。</p>
 *
 * @since 0.1.0
 */
public final class AdminPortsFactory {
    /** 工具类，禁止实例化。 */
    private AdminPortsFactory() {
    }

    /**
     * 装配管理面全部领域端口。
     *
     * <p>装配流程：先构造 CP 状态供应器（未启用 CP 时为 null）→ 依次装配只读查询端口 →
     * 按能力开关装配 CP/同步动作端口 → 构建不可变 {@link AdminPorts}。</p>
     *
     * @param engine           本地 AP 引擎，不能为空
     * @param subscriptions    订阅注册表，不能为空
     * @param dispatcher       推送分发器，不能为空
     * @param clusterRuntime   集群运行时；单节点模式为 null
     * @param cpRuntime        CP 运行时；未启用 CP 时为 null
     * @param metrics          节点级共享指标注册表，不能为空
     * @param health           健康/就绪探针端口，可为 null（无检查 UP 兜底）
     * @param clock            注入时钟，不能为空
     * @param options          服务端启动选项，不能为空
     * @param localPortSupplier 本节点 gRPC 实际监听端口供应器（兼容 port=0），不能为空
     * @return 管理面端口集合，永不为 null
     */
    public static AdminPorts create(ApEngine engine, SubscriptionRegistry subscriptions, PushDispatcher dispatcher,
                                    final ClusterRuntime clusterRuntime, final CpRuntime cpRuntime,
                                    MetricsRegistry metrics, HealthPort health, Clock clock, ServerOptions options,
                                    IntSupplier localPortSupplier) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(subscriptions, "subscriptions");
        Objects.requireNonNull(dispatcher, "dispatcher");
        Objects.requireNonNull(metrics, "metrics");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(localPortSupplier, "localPortSupplier");

        // CP 状态供应器：每次查询读取投影缓存当前不可变状态引用（无锁、不阻塞 Raft apply）。
        final Supplier<CpViewState> cpStateSupplier = cpRuntime == null ? null : new Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return cpRuntime.projectionCache().state();
            }
        };

        ServiceCatalogPort serviceCatalog = new AdminServiceCatalogAdapter(engine, cpStateSupplier, clock);
        InstanceQueryPort instanceQueries = new AdminInstanceQueryAdapter(engine, cpStateSupplier, clock);
        SessionQueryPort sessions = new AdminSessionQueryAdapter(engine);
        PushStatusPort pushStatus = new AdminPushStatusAdapter(engine, subscriptions, dispatcher, clock);
        ClusterPort cluster = new AdminClusterAdapter(engine, clusterRuntime, cpRuntime, subscriptions, dispatcher,
                clock, options.advertiseHost(), options.upEpoch(), clusterRuntime != null, localPortSupplier);
        SyncStatusPort syncStatus = clusterRuntime == null ? null
                : new AdminSyncStatusAdapter(engine, clusterRuntime.coordinator(), clock);
        SyncActionPort syncActions = clusterRuntime == null ? null
                : new AdminSyncActionAdapter(clusterRuntime, engine.localSourceNodeId());
        CpAdminPort cp = cpRuntime == null ? null : new CpAdminPortAdapter(cpRuntime.controlService());
        // Gauge 指标在每次管理面读取快照前按需采样（只读、无额外后台线程）。
        NodeMetricsCollector nodeMetricsCollector = new NodeMetricsCollector(engine, subscriptions, dispatcher,
                clusterRuntime, metrics);
        MetricsPort metricsPort = new AdminMetricsAdapter(metrics, nodeMetricsCollector);

        return AdminPorts.builder()
                .serviceCatalog(serviceCatalog)
                .instanceQueries(instanceQueries)
                .sessions(sessions)
                .pushStatus(pushStatus)
                .cluster(cluster)
                .syncStatus(syncStatus)
                .syncActions(syncActions)
                .cp(cp)
                .metrics(metricsPort)
                .health(health)
                .build();
    }
}
