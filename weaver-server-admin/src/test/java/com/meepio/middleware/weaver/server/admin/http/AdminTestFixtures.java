package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.TickSource;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterPort;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminPort;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import com.meepio.middleware.weaver.server.admin.instance.InstanceQueryPort;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.metrics.MetricsPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;
import com.meepio.middleware.weaver.server.admin.query.InstanceQuery;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.query.ServiceQuery;
import com.meepio.middleware.weaver.server.admin.service.ServiceCatalogPort;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import com.meepio.middleware.weaver.server.admin.session.SessionQueryPort;
import com.meepio.middleware.weaver.server.admin.session.SessionView;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 管理 HTTP 层测试夹具：提供可控时钟、统一 Fake 领域端口实现与请求/JSON 构造辅助。
 *
 * <p>集中定义 Fake 端口可以让分发器测试只关注路由、鉴权、审计与错误映射逻辑，
 * 不依赖任一真实 AP/CP 状态机实现；所有返回数据都可在用例内按需覆盖。</p>
 */
final class AdminTestFixtures {
    /** 测试用 JSON 编解码器（无额外配置，构造请求体与解析响应信封共用）。 */
    static final ObjectMapper MAPPER = new ObjectMapper();

    /** 工具类禁止实例化。 */
    private AdminTestFixtures() {
    }

    /**
     * 可控测试时钟：同时实现墙上时钟与单调 tick 源，便于验证请求耗时、指标快照时间与令牌桶补充。
     */
    static final class TestClock implements Clock, TickSource {
        /** 当前毫秒时间（墙上时间与 tick 同步前进）。 */
        private long nowMs;

        /**
         * @param initialMs 初始毫秒时间
         */
        TestClock(long initialMs) {
            this.nowMs = initialMs;
        }

        @Override
        public long currentTimeMillis() {
            return nowMs;
        }

        @Override
        public long tickMillis() {
            return nowMs;
        }

        /** 推进虚拟时间，用于触发令牌桶补充。 */
        void advance(long deltaMs) {
            nowMs += deltaMs;
        }
    }

    /**
     * 构造统一测试请求：请求头按小写存储，可选携带 Bearer Token。
     *
     * @param method    HTTP 方法
     * @param path      原始路径
     * @param query     原始查询串，可为 null
     * @param token     Bearer Token 原始值，可为 null
     * @param body      请求体，可为 null
     * @param requestId 请求标识
     * @param startedAtMs 请求开始毫秒时间
     * @return 不可变请求视图
     */
    static AdminHttpRequest request(String method, String path, String query, String token,
                                    byte[] body, String requestId, long startedAtMs) {
        // 新 API 要求服务标识接口显式携带 group；测试辅助为旧用例默认补 group=default，
        // 缺 group 的拒绝行为由 requestWithoutGroup 用例单独覆盖。
        String effectiveQuery = query;
        if (path != null && (path.contains("/services/") || path.contains("/sync/status/"))) {
            if (effectiveQuery == null || effectiveQuery.isEmpty()) {
                effectiveQuery = "group=default";
            } else if (!effectiveQuery.contains("group=")) {
                effectiveQuery = effectiveQuery + "&group=default";
            }
        }
        return requestWithoutGroup(method, path, effectiveQuery, token, body, requestId, startedAtMs);
    }

    /** 构造不自动补 group 的原始请求，用于验证必填 group 参数校验。 */
    static AdminHttpRequest requestWithoutGroup(String method, String path, String query, String token,
                                                byte[] body, String requestId, long startedAtMs) {
        Map<String, String> headers = new HashMap<String, String>();
        if (token != null) {
            headers.put("authorization", "Bearer " + token);
        }
        return new AdminHttpRequest(method, path, query, headers, body, requestId, startedAtMs);
    }

    /**
     * 把 JSON 对象节点序列化为请求体字节。
     *
     * @param node JSON 对象节点
     * @return UTF-8 JSON 字节
     */
    static byte[] jsonBytes(ObjectNode node) {
        try {
            return MAPPER.writeValueAsBytes(node);
        } catch (IOException e) {
            throw new IllegalStateException("failed to serialize test json", e);
        }
    }

    /**
     * 构造空 JSON 对象节点。
     *
     * @return 新的 JSON 对象节点
     */
    static ObjectNode objectNode() {
        return MAPPER.createObjectNode();
    }

    /**
     * 统一 Fake 领域端口：同时实现全部管理端口，便于按用例配置返回值和捕获入参。
     */
    static final class FakeBackend implements ServiceCatalogPort, InstanceQueryPort, SessionQueryPort,
            PushStatusPort, ClusterPort, SyncActionPort, CpAdminPort, MetricsPort {
        /** 服务目录分页列表返回值。 */
        PageResult<ServiceSummary> servicesResult;
        /** 服务摘要详情返回值。 */
        ServiceSummary serviceSummary;
        /** 实例分页列表返回值。 */
        PageResult<InstanceView> instancesResult;
        /** 实例详情返回值。 */
        InstanceView instanceView;
        /** 会话分页列表返回值。 */
        PageResult<SessionView> sessionsResult;
        /** 会话详情返回值。 */
        SessionView sessionView;
        /** 推送状态返回值。 */
        PushStatusView pushStatus;
        /** 集群总览返回值。 */
        ClusterOverview overview;
        /** 成员列表返回值。 */
        List<MemberView> members;
        /** 同步状态分页列表返回值。 */
        PageResult<SyncStatusView> syncStatuses;
        /** 同步状态详情返回值。 */
        SyncStatusView syncStatus;
        /** 同步动作返回值。 */
        SyncActionResult syncActionResult;
        /** CP 写结果返回值。 */
        CpAdminWriteResult writeResult;
        /** CP 读结果返回值。 */
        CpAdminReadResult readResult;
        /** 非空时 CP 写调用抛出该异常（模拟 CP 服务层错误）。 */
        RuntimeException writeFailure;
        /** 非空时 CP 读调用抛出该异常（模拟 CP 服务层错误）。 */
        RuntimeException readFailure;
        /** 指标列表返回值。 */
        List<MetricView> metrics;

        /** 最近一次服务目录查询入参。 */
        ServiceQuery lastServiceQuery;
        /** 最近一次服务详情查询服务标识。 */
        ServiceId lastDescribedService;
        /** 最近一次实例列表查询入参。 */
        InstanceQuery lastInstanceQuery;
        /** 最近一次实例查询视图模式。 */
        InstanceViewMode lastInstanceMode;
        /** 最近一次实例详情查询服务标识。 */
        ServiceId lastInstanceDescribeService;
        /** 最近一次实例详情查询主机。 */
        String lastInstanceDescribeHost;
        /** 最近一次实例详情查询端口。 */
        int lastInstanceDescribePort;
        /** 最近一次同步动作目标服务。 */
        ServiceId lastSyncActionService;
        /** 同步动作调用次数。 */
        int syncActionCalls;
        /** CP 写调用次数。 */
        int writeCalls;
        /** 最近一次 CP 写请求。 */
        CpAdminWriteRequest lastWriteRequest;
        /** 最近一次 CP 读请求。 */
        CpAdminReadRequest lastReadRequest;

        @Override
        public PageResult<ServiceSummary> list(ServiceQuery query) {
            lastServiceQuery = query;
            return servicesResult;
        }

        @Override
        public ServiceSummary describe(ServiceId service) {
            lastDescribedService = service;
            return serviceSummary;
        }

        @Override
        public PageResult<InstanceView> list(InstanceQuery query, InstanceViewMode mode) {
            lastInstanceQuery = query;
            lastInstanceMode = mode;
            return instancesResult;
        }

        @Override
        public InstanceView describe(ServiceId service, String host, int port, InstanceViewMode mode) {
            lastInstanceDescribeService = service;
            lastInstanceDescribeHost = host;
            lastInstanceDescribePort = port;
            lastInstanceMode = mode;
            return instanceView;
        }

        @Override
        public PageResult<SessionView> list(PageRequest page) {
            return sessionsResult;
        }

        @Override
        public SessionView describe(String sessionId) {
            return sessionView;
        }

        @Override
        public PushStatusView status() {
            return pushStatus;
        }

        @Override
        public ClusterOverview overview() {
            return overview;
        }

        @Override
        public List<MemberView> members() {
            return members;
        }

        public SyncStatusView status(String sourceNodeId, ServiceId service) {
            return syncStatus;
        }

        @Override
        public SyncActionResult triggerDigestCheck(ServiceId service) {
            lastSyncActionService = service;
            syncActionCalls++;
            return syncActionResult;
        }

        @Override
        public SyncActionResult triggerSnapshotSync(ServiceId service) {
            lastSyncActionService = service;
            syncActionCalls++;
            return syncActionResult;
        }

        @Override
        public CpAdminWriteResult write(CpAdminWriteRequest request) {
            lastWriteRequest = request;
            writeCalls++;
            if (writeFailure != null) {
                throw writeFailure;
            }
            return writeResult;
        }

        @Override
        public CpAdminReadResult read(CpAdminReadRequest request) {
            lastReadRequest = request;
            if (readFailure != null) {
                throw readFailure;
            }
            return readResult;
        }

        @Override
        public List<MetricView> snapshot() {
            return metrics;
        }

        /**
         * 返回同步状态端口适配器：{@link SyncStatusPort#list(PageRequest)} 与会话端口的
         * {@code list(PageRequest)} 返回类型不同，无法在同一个类中同时实现，故用委托适配器隔离。
         *
         * @return 同步状态端口视图，读写共享外层 Fake 的可配置字段
         */
        SyncStatusPort syncStatusPort() {
            return new FakeSyncStatus(this);
        }

        /**
         * 同步状态端口委托实现：把请求转发到外层 {@link FakeBackend} 的字段与状态。
         */
        private static final class FakeSyncStatus implements SyncStatusPort {
            /** 外层共享夹具。 */
            private final FakeBackend delegate;

            /**
             * @param delegate 外层共享夹具
             */
            FakeSyncStatus(FakeBackend delegate) {
                this.delegate = delegate;
            }

            @Override
            public PageResult<SyncStatusView> list(PageRequest page) {
                return delegate.syncStatuses;
            }

            @Override
            public SyncStatusView status(String sourceNodeId, ServiceId service) {
                return delegate.status(sourceNodeId, service);
            }
        }

        /** 填充一个默认实例视图，便于脱敏与投影断言。 */
        static InstanceView sampleInstance(ServiceId service) {
            return InstanceView.builder()
                    .service(service)
                    .host("10.0.0.1")
                    .port(8080)
                    .instanceId("inst-1")
                    .sourceNodeId("node-a")
                    .epoch(3L)
                    .seq(9L)
                    .durability("EPHEMERAL")
                    .health("HEALTHY")
                    .weight(100)
                    .enabled(true)
                    .ephemeralAlive(true)
                    .apRev(5L)
                    .cpRev(7L)
                    .sessionId("sess-1")
                    .metadata(Collections.singletonMap("env", "prod"))
                    .protocol("http")
                    .zone("z1")
                    .region("r1")
                    .version("1.0.0")
                    .healthSourceNodeId("node-a")
                    .healthProbeEpoch(2L)
                    .healthProbeSeq(11L)
                    .createdAtMs(900L)
                    .deleted(true)
                    .deleteReason("SESSION_EXPIRED")
                    .viewMode(InstanceViewMode.CLIENT_MERGED.name())
                    .capturedAtMs(1000L)
                    .build();
        }
    }
}
