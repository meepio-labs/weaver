package com.meepio.middleware.weaver.server.admin.http;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.TickSource;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditLog;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecorder;
import com.meepio.middleware.weaver.server.admin.audit.FileAdminAuditLog;
import com.meepio.middleware.weaver.server.admin.audit.InMemoryAdminAuditLog;
import com.meepio.middleware.weaver.server.admin.auth.AdminAuthenticator;
import com.meepio.middleware.weaver.server.admin.auth.StaticBearerTokenAuthenticator;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 管理后台 HTTP 服务器：基于 JDK 自带 {@code com.sun.net.httpserver.HttpServer} 的轻量外壳。
 *
 * <p>为什么不自建 Netty 服务器：管理面只是薄适配层，流量远低于数据面，且必须与数据面
 * gRPC/推送/同步线程池完全隔离。使用 JDK 内置 HTTP 服务器可以做到零额外依赖、独立线程池，
 * 同时把「HTTP 传输细节 → {@link AdminHttpRequest} → {@link AdminDispatcher} → {@link AdminHttpResponse}」
 * 的转换收敛在本类，便于单元测试直接对分发器做断言。</p>
 *
 * <p>关键职责：</p>
 * <ul>
 *   <li>启动/停止监听，使用独立固定线程池（线程名 {@code weaver-admin-http-N}，守护线程），
 *       线程数由 {@link AdminServerConfig#workerThreads()} 控制；</li>
 *   <li>把 HTTP 请求转换为不可变 {@link AdminHttpRequest}：小写请求头、原始路径与查询串、
 *       限制大小的请求体、合法的 {@code X-Request-Id}；</li>
 *   <li>请求体读取同时校验 {@code Content-Length} 声明值与实际字节数，超限或非法一律按
 *       {@code INVALID_ARGUMENT}（400）返回，而不是读入内存后才发现；</li>
 *   <li>把 {@link AdminHttpResponse} 序列化为统一 JSON 信封，并按业务错误码映射 HTTP 状态码
 *       （状态码只由 {@link HttpErrorMapper} 派生，本类不自行定义状态码）；</li>
 *   <li>固定响应头：JSON 响应为 {@code Content-Type: application/json; charset=utf-8}，原始文本响应
 *       （Prometheus 指标）使用响应自带 Content-Type；统一带 {@code Cache-Control: no-store}、
 *       {@code X-Request-Id}，存在重试建议时补充 {@code Retry-After}。</li>
 * </ul>
 *
 * <p>错误兜底：请求解析阶段抛出的非法输入（非法 URL 编码、非法 Content-Length、请求体超限）映射为
 * {@code INVALID_ARGUMENT}；任何未预期异常映射为 {@code INTERNAL}，并且绝不把异常堆栈返回给调用方。</p>
 *
 * <p>线程模型：{@link #start()} / {@link #stop()} 使用本实例锁保证幂等；请求处理在独立线程池并发执行，
 * 分发器与端口实现均为线程安全。</p>
 *
 * @since 0.1.0
 */
public final class AdminHttpServer {
    /** 日志记录器。 */
    private static final Logger LOG = LoggerFactory.getLogger(AdminHttpServer.class);

    /** 响应内容类型（固定 JSON + UTF-8）。 */
    private static final String CONTENT_TYPE_JSON = "application/json; charset=utf-8";

    /** 请求/响应关联标识头名称。 */
    private static final String HEADER_REQUEST_ID = "X-Request-Id";

    /** HTTP 监听 backlog（由内核排队，不直接代表并发上限）。 */
    private static final int LISTEN_BACKLOG = 128;

    /** 请求体读取缓冲区大小。 */
    private static final int BODY_BUFFER_BYTES = 4096;

    /** 管理面配置。 */
    private final AdminServerConfig config;
    /** JSON 视图书写器（统一响应信封序列化）。 */
    private final AdminJsonViews views;
    /** 注入时钟（请求开始时间）。 */
    private final Clock clock;
    /** 请求分发器。 */
    private final AdminDispatcher dispatcher;
    /** 审计日志存储（显式注入或按配置创建；停机时统一关闭刷盘）。 */
    private final AdminAuditLog auditLog;

    /** 底层 HTTP 服务器；未启动时为 null。 */
    private HttpServer server;
    /** 管理 HTTP 独立线程池；未启动时为 null。 */
    private ExecutorService executor;
    /** 实际绑定端口（配置端口为 0 时由内核分配）；未启动时为 0。 */
    private volatile int boundPort;

    /**
     * 构造管理 HTTP 服务器（显式注入认证器与审计日志，便于生产替换与测试隔离）。
     *
     * @param config        管理面配置，不能为空
     * @param ports         领域端口集合，不能为空
     * @param authenticator 认证器，不能为空
     * @param auditLog      审计日志存储，不能为空
     * @param clock         注入时钟，不能为空
     * @param tickSource    单调 tick 源（驱动分发器限流桶），不能为空
     */
    public AdminHttpServer(AdminServerConfig config, AdminPorts ports, AdminAuthenticator authenticator,
                           AdminAuditLog auditLog, Clock clock, TickSource tickSource) {
        this.config = Objects.requireNonNull(config, "config");
        Objects.requireNonNull(ports, "ports");
        Objects.requireNonNull(authenticator, "authenticator");
        this.auditLog = Objects.requireNonNull(auditLog, "auditLog");
        this.clock = Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(tickSource, "tickSource");
        this.views = new AdminJsonViews();
        AdminAuditRecorder recorder = new AdminAuditRecorder(auditLog, clock);
        this.dispatcher = new AdminDispatcher(config, ports, authenticator, recorder, auditLog, views,
                clock, tickSource);
    }

    /**
     * 便捷构造：使用配置里的静态 Bearer Token 规格创建认证器；审计日志按配置选择
     * 有界内存实现（默认）或异步 JSON Lines 文件持久化实现（配置了 {@code auditLogFile} 时）。
     *
     * @param config     管理面配置，不能为空
     * @param ports      领域端口集合，不能为空
     * @param clock      注入时钟，不能为空
     * @param tickSource 单调 tick 源，不能为空
     */
    public AdminHttpServer(AdminServerConfig config, AdminPorts ports, Clock clock, TickSource tickSource) {
        this(config, ports,
                new StaticBearerTokenAuthenticator(config.tokenSpecs()),
                createAuditLog(config),
                clock, tickSource);
    }

    /**
     * 按管理配置创建审计日志存储：未配置文件路径时使用有界内存实现；配置路径时创建
     * {@link FileAdminAuditLog}（打开失败直接抛异常，避免“声称持久化实际不落盘”）。
     *
     * @param config 管理面配置，不能为空
     * @return 审计日志存储
     */
    private static AdminAuditLog createAuditLog(AdminServerConfig config) {
        if (config.auditLogFile() == null) {
            return new InMemoryAdminAuditLog(config.auditMaxEntries());
        }
        return new FileAdminAuditLog(Paths.get(config.auditLogFile()), config.auditMaxEntries());
    }

    /**
     * 启动管理 HTTP 服务。
     *
     * <p>幂等：已启动时直接返回。启动步骤：绑定地址与端口 → 创建独立线程池 → 注册根上下文 →
     * 启动并记录实际绑定端口。任何一步失败都会抛出 {@link IOException}（端口占用等），由组合根决定是否终止进程。</p>
     *
     * @throws IOException 绑定端口或启动失败时
     */
    public synchronized void start() throws IOException {
        if (server != null) {
            return;
        }
        HttpServer created = HttpServer.create(new InetSocketAddress(config.host(), config.port()),
                LISTEN_BACKLOG);
        ExecutorService pool = Executors.newFixedThreadPool(config.workerThreads(),
                new NamedThreadFactory("weaver-admin-http", true));
        created.createContext("/", new ExchangeHandler());
        created.setExecutor(pool);
        // 先发布字段再启动，避免请求进入时字段尚为 null。
        this.server = created;
        this.executor = pool;
        created.start();
        this.boundPort = created.getAddress().getPort();
        LOG.info("weaver admin http server started on {}:{}", config.host(), boundPort);
    }

    /**
     * 停止管理 HTTP 服务（幂等）。
     *
     * <p>停止流程：立即停止接收新请求（delay=0）→ 关闭独立线程池（中断在工作请求）→ 关闭审计日志
     * （刷出待落盘记录）→ 清理状态。管理面停止不影响数据面 AP/CP 运行。</p>
     */
    public synchronized void stop() {
        if (server == null) {
            // 构造了文件审计但尚未启动即关闭时，也要释放审计写线程。
            closeAuditLogSafely();
            return;
        }
        try {
            server.stop(0);
        } catch (RuntimeException e) {
            LOG.warn("failed to stop weaver admin http server cleanly", e);
        }
        server = null;
        ExecutorService pool = executor;
        executor = null;
        if (pool != null) {
            pool.shutdownNow();
        }
        boundPort = 0;
        closeAuditLogSafely();
    }

    /** 关闭审计日志（幂等）；异常只记录警告，不阻断管理服务器停机。 */
    private void closeAuditLogSafely() {
        try {
            auditLog.close();
        } catch (RuntimeException e) {
            LOG.warn("failed to close weaver admin audit log cleanly", e);
        }
    }

    /** @return 是否已启动 */
    public synchronized boolean isRunning() {
        return server != null;
    }

    /** @return 实际绑定端口；未启动时为 0 */
    public int port() {
        return boundPort;
    }

    // ------------------------------------------------------------------
    // HTTP 交换处理
    // ------------------------------------------------------------------

    /**
     * 单个 HTTP 交换的处理入口：把请求转换为分发器输入，执行后写回 JSON 响应，并保证连接关闭。
     */
    private final class ExchangeHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) {
            AdminHttpResponse response;
            try {
                // 请求解析阶段错误：非法 URL 编码、Content-Length 非法或请求体超限等。
                AdminHttpRequest request = buildRequest(exchange);
                // 内置管理控制台页面：仅静态 HTML（不含凭据/数据），免鉴权且不占 API 限流；
                // 页面内所有操作仍调用 /weaver/admin/v1/* API，由分发器统一鉴权、限流与审计。
                response = AdminConsolePage.isConsoleRequest(request)
                        ? AdminConsolePage.response(request)
                        : dispatcher.handle(request);
            } catch (BadRequestException e) {
                response = AdminHttpResponse.error(requestIdOf(exchange), ErrorCode.INVALID_ARGUMENT,
                        e.getMessage());
            } catch (RuntimeException e) {
                LOG.error("unexpected error handling admin http request", e);
                response = AdminHttpResponse.error(requestIdOf(exchange), ErrorCode.INTERNAL,
                        "internal server error");
            }
            try {
                writeResponse(exchange, response);
            } catch (IOException e) {
                LOG.warn("failed to write admin http response, requestId={}", response.requestId(), e);
            } catch (RuntimeException e) {
                LOG.warn("unexpected failure writing admin http response, requestId={}",
                        response.requestId(), e);
            } finally {
                // 无论成功或失败都必须关闭交换，释放底层连接与流资源。
                exchange.close();
            }
        }
    }

    /**
     * 把 JDK HTTP 交换转换为管理请求视图。
     *
     * <p>局部流程：记录开始时间 → 收集小写请求头 → 解析/生成 requestId → 读取并校验请求体 →
     * 构造 {@link AdminHttpRequest}（路径段与查询参数在此完成 URL 解码，非法编码转为 400）。</p>
     *
     * @param exchange HTTP 交换
     * @return 不可变请求视图
     */
    private AdminHttpRequest buildRequest(HttpExchange exchange) {
        long startedAtMs = clock.currentTimeMillis();
        String method = exchange.getRequestMethod();
        URI uri = exchange.getRequestURI();
        String rawPath = uri == null ? "/" : uri.getRawPath();
        String rawQuery = uri == null ? null : uri.getRawQuery();
        Map<String, String> headers = collectHeaders(exchange.getRequestHeaders());
        String requestId = AdminHttpRequest.resolveRequestId(headers.get("x-request-id"));
        byte[] body = readBody(exchange);
        try {
            return new AdminHttpRequest(method, rawPath, rawQuery, headers, body, requestId, startedAtMs);
        } catch (IllegalArgumentException e) {
            throw new BadRequestException(messageOrDefault(e.getMessage(), "invalid request url"));
        }
    }

    /**
     * 收集请求头：键统一转小写并取同名头第一个值，符合 {@link AdminHttpRequest} 的访问约定。
     *
     * @param source 原始请求头
     * @return 小写键请求头映射
     */
    private static Map<String, String> collectHeaders(Headers source) {
        Map<String, String> result = new LinkedHashMap<String, String>();
        if (source == null) {
            return result;
        }
        for (Map.Entry<String, List<String>> entry : source.entrySet()) {
            String key = entry.getKey();
            List<String> values = entry.getValue();
            if (key != null && values != null && !values.isEmpty() && values.get(0) != null) {
                result.put(key.toLowerCase(Locale.ROOT), values.get(0));
            }
        }
        return result;
    }

    /**
     * 读取请求体并做大小与长度一致性校验。
     *
     * <p>关键流程：</p>
     * <ol>
     *   <li>解析 {@code Content-Length}（缺失视为未知，允许 chunked 或空体）；</li>
     *   <li>声明长度超过 {@link AdminServerConfig#maxBodyBytes()} 立即拒绝，避免无谓读取；</li>
     *   <li>边读边累加，实际字节数超过上限同样立即拒绝（防止伪造小 Content-Length 绕过）；</li>
     *   <li>若声明了长度，最终校验实际字节数与声明一致，不一致视为非法请求。</li>
     * </ol>
     *
     * @param exchange HTTP 交换
     * @return 请求体字节（空体为空数组）
     */
    private byte[] readBody(HttpExchange exchange) {
        long declaredLength = parseContentLength(exchange);
        int maxBytes = config.maxBodyBytes();
        if (declaredLength > maxBytes) {
            throw new BadRequestException("request body exceeds max size " + maxBytes);
        }
        InputStream input;
        try {
            input = exchange.getRequestBody();
        } catch (RuntimeException e) {
            throw new BadRequestException("failed to open request body");
        }
        if (input == null) {
            if (declaredLength > 0L) {
                throw new BadRequestException("request body missing");
            }
            return new byte[0];
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[BODY_BUFFER_BYTES];
        try {
            int read;
            while ((read = input.read(chunk)) != -1) {
                if (read == 0) {
                    continue;
                }
                if (buffer.size() + read > maxBytes) {
                    throw new BadRequestException("request body exceeds max size " + maxBytes);
                }
                buffer.write(chunk, 0, read);
            }
        } catch (IOException e) {
            throw new BadRequestException("failed to read request body");
        }
        if (declaredLength >= 0L && buffer.size() != declaredLength) {
            throw new BadRequestException("content-length does not match request body size");
        }
        return buffer.toByteArray();
    }

    /**
     * 解析 {@code Content-Length} 请求头。
     *
     * @param exchange HTTP 交换
     * @return 声明长度；缺失返回 -1
     * @throws BadRequestException 头非整数或为负数时
     */
    private static long parseContentLength(HttpExchange exchange) {
        String raw = exchange.getRequestHeaders().getFirst("Content-Length");
        if (raw == null || raw.trim().isEmpty()) {
            return -1L;
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new BadRequestException("invalid Content-Length header");
        }
        if (value < 0L) {
            throw new BadRequestException("invalid Content-Length header");
        }
        return value;
    }

    /**
     * 写回统一 JSON 信封响应。
     *
     * <p>状态码来自 {@link AdminHttpResponse#status()}（由 {@code ErrorCode} 派生），响应体来自
     * {@link AdminJsonViews#envelope(AdminHttpResponse)}；序列化异常兜底为 500 与极简 JSON。</p>
     *
     * @param exchange HTTP 交换
     * @param response 响应模型
     * @throws IOException 写出失败时
     */
    private void writeResponse(HttpExchange exchange, AdminHttpResponse response) throws IOException {
        byte[] payload;
        int status = response.status();
        String contentType = CONTENT_TYPE_JSON;
        if (response.isRaw()) {
            // 原始响应（如 Prometheus 文本指标）直接输出字节，不套 JSON 信封。
            payload = response.rawBody();
            contentType = response.rawContentType();
        } else {
            try {
                payload = views.envelope(response);
            } catch (RuntimeException e) {
                LOG.error("failed to serialize admin response envelope, requestId={}",
                        response.requestId(), e);
                status = 500;
                payload = fallbackEnvelope(response.requestId());
            }
        }
        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", contentType);
        headers.set("Cache-Control", "no-store");
        headers.set(HEADER_REQUEST_ID, response.requestId());
        if (response.retryAfterMs() > 0L) {
            // Retry-After 以秒为单位，向上取整且至少 1 秒。
            long seconds = (response.retryAfterMs() + 999L) / 1000L;
            headers.set("Retry-After", Long.toString(Math.max(1L, seconds)));
        }
        exchange.sendResponseHeaders(status, payload.length);
        OutputStream output = exchange.getResponseBody();
        output.write(payload);
        output.flush();
    }

    /**
     * 从未解析的请求头安全获取/生成 requestId，用于解析阶段失败的响应关联。
     *
     * @param exchange HTTP 交换
     * @return 合法请求标识
     */
    private static String requestIdOf(HttpExchange exchange) {
        Headers headers = exchange.getRequestHeaders();
        String raw = headers == null ? null : headers.getFirst(HEADER_REQUEST_ID);
        return AdminHttpRequest.resolveRequestId(raw);
    }

    /**
     * 序列化失败兜底信封：保证客户端始终能拿到可解析 JSON。
     *
     * @param requestId 请求标识
     * @return UTF-8 JSON 字节
     */
    private static byte[] fallbackEnvelope(String requestId) {
        String safeId = requestId == null || requestId.isEmpty() ? "-" : requestId;
        String json = "{\"code\":\"INTERNAL\",\"message\":\"internal server error\",\"requestId\":\""
                + safeId + "\",\"retryable\":false}";
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 归一化错误消息，避免 400 响应 message 为空。
     *
     * @param message      原始消息
     * @param defaultValue 默认消息
     * @return 非空消息
     */
    private static String messageOrDefault(String message, String defaultValue) {
        return message == null || message.trim().isEmpty() ? defaultValue : message;
    }

    /**
     * 请求解析阶段的可预期非法输入异常：由交换处理器映射为 {@code INVALID_ARGUMENT}（400）。
     */
    private static final class BadRequestException extends RuntimeException {
        /** 序列化版本号（异常不跨进程传输，仅满足规范）。 */
        private static final long serialVersionUID = 1L;

        /**
         * @param message 可读错误说明
         */
        private BadRequestException(String message) {
            super(message);
        }
    }
}
