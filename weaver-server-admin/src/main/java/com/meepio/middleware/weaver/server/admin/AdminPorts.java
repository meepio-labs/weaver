package com.meepio.middleware.weaver.server.admin;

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

/**
 * 管理面依赖的领域端口集合：把所有只读查询与受控动作端口的装配集中在一个不可变对象里，
 * 避免路由/HTTP 服务器构造器参数膨胀，也让组合根（{@code weaver-server}）只负责“装配适配器”。
 *
 * <p>端口边界约定：</p>
 * <ul>
 *   <li>端口实现由服务端组合根提供，管理模块不直接引用 AP/CP 状态机内部类型；</li>
 *   <li>允许端口为 {@code null}（表示该能力未启用，例如单节点未启用 CP），对应路由返回
 *       {@code UNSUPPORTED}（HTTP 501），而不是伪造空数据；</li>
 *   <li>端口实现必须线程安全，且读操作只能做无副作用投影，不能修改 AP/CP 状态。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象，可在管理 HTTP 线程池中安全共享。</p>
 *
 * @since 0.1.0
 */
public final class AdminPorts {
    /** 服务目录查询端口。 */
    private final ServiceCatalogPort serviceCatalog;
    /** 实例查询端口（业务合并视图 + 内部调试视图）。 */
    private final InstanceQueryPort instanceQueries;
    /** 会话查询端口（永不返回 resumeToken）。 */
    private final SessionQueryPort sessions;
    /** 推送状态查询端口。 */
    private final PushStatusPort pushStatus;
    /** 集群/成员/AP epoch/Raft 概览端口。 */
    private final ClusterPort cluster;
    /** 集群同步状态查询端口。 */
    private final SyncStatusPort syncStatus;
    /** 受控同步动作端口（触发摘要校验/快照对齐），可为 null。 */
    private final SyncActionPort syncActions;
    /** CP 读/写转发端口，可为 null（未启用 CP 时返回 UNSUPPORTED）。 */
    private final CpAdminPort cp;
    /** 指标快照端口。 */
    private final MetricsPort metrics;
    /** 健康/就绪探针端口（可为 null，此时探针按无检查 UP 兜底）。 */
    private final HealthPort health;

    private AdminPorts(Builder builder) {
        this.serviceCatalog = builder.serviceCatalog;
        this.instanceQueries = builder.instanceQueries;
        this.sessions = builder.sessions;
        this.pushStatus = builder.pushStatus;
        this.cluster = builder.cluster;
        this.syncStatus = builder.syncStatus;
        this.syncActions = builder.syncActions;
        this.cp = builder.cp;
        this.metrics = builder.metrics;
        this.health = builder.health;
    }

    /** @return 端口集合构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 服务目录查询端口，可为 null */
    public ServiceCatalogPort serviceCatalog() {
        return serviceCatalog;
    }

    /** @return 实例查询端口，可为 null */
    public InstanceQueryPort instanceQueries() {
        return instanceQueries;
    }

    /** @return 会话查询端口，可为 null */
    public SessionQueryPort sessions() {
        return sessions;
    }

    /** @return 推送状态端口，可为 null */
    public PushStatusPort pushStatus() {
        return pushStatus;
    }

    /** @return 集群概览端口，可为 null */
    public ClusterPort cluster() {
        return cluster;
    }

    /** @return 同步状态端口，可为 null */
    public SyncStatusPort syncStatus() {
        return syncStatus;
    }

    /** @return 同步受控动作端口，可为 null */
    public SyncActionPort syncActions() {
        return syncActions;
    }

    /** @return CP 读/写端口，可为 null */
    public CpAdminPort cp() {
        return cp;
    }

    /** @return 指标快照端口，可为 null */
    public MetricsPort metrics() {
        return metrics;
    }

    /** @return 健康/就绪探针端口，可为 null */
    public HealthPort health() {
        return health;
    }

    /**
     * 端口集合构造器：每个端口独立设置，未设置即表示能力未启用。
     */
    public static final class Builder {
        /** 服务目录查询端口。 */
        private ServiceCatalogPort serviceCatalog;
        /** 实例查询端口。 */
        private InstanceQueryPort instanceQueries;
        /** 会话查询端口。 */
        private SessionQueryPort sessions;
        /** 推送状态端口。 */
        private PushStatusPort pushStatus;
        /** 集群概览端口。 */
        private ClusterPort cluster;
        /** 同步状态端口。 */
        private SyncStatusPort syncStatus;
        /** 同步受控动作端口。 */
        private SyncActionPort syncActions;
        /** CP 读/写端口。 */
        private CpAdminPort cp;
        /** 指标快照端口。 */
        private MetricsPort metrics;
        /** 健康/就绪探针端口。 */
        private HealthPort health;

        private Builder() {
        }

        /** 设置服务目录查询端口。 */
        public Builder serviceCatalog(ServiceCatalogPort serviceCatalog) {
            this.serviceCatalog = serviceCatalog;
            return this;
        }

        /** 设置实例查询端口。 */
        public Builder instanceQueries(InstanceQueryPort instanceQueries) {
            this.instanceQueries = instanceQueries;
            return this;
        }

        /** 设置会话查询端口。 */
        public Builder sessions(SessionQueryPort sessions) {
            this.sessions = sessions;
            return this;
        }

        /** 设置推送状态端口。 */
        public Builder pushStatus(PushStatusPort pushStatus) {
            this.pushStatus = pushStatus;
            return this;
        }

        /** 设置集群概览端口。 */
        public Builder cluster(ClusterPort cluster) {
            this.cluster = cluster;
            return this;
        }

        /** 设置同步状态端口。 */
        public Builder syncStatus(SyncStatusPort syncStatus) {
            this.syncStatus = syncStatus;
            return this;
        }

        /** 设置同步受控动作端口。 */
        public Builder syncActions(SyncActionPort syncActions) {
            this.syncActions = syncActions;
            return this;
        }

        /** 设置 CP 读/写端口。 */
        public Builder cp(CpAdminPort cp) {
            this.cp = cp;
            return this;
        }

        /** 设置指标快照端口。 */
        public Builder metrics(MetricsPort metrics) {
            this.metrics = metrics;
            return this;
        }

        /** 设置健康/就绪探针端口。 */
        public Builder health(HealthPort health) {
            this.health = health;
            return this;
        }

        /**
         * 构建不可变端口集合。
         *
         * @return 端口集合
         */
        public AdminPorts build() {
            return new AdminPorts(this);
        }
    }
}
