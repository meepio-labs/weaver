package com.meepio.middleware.weaver.server.admin.config;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 管理 HTTP 适配层（{@code weaver-server-admin}）的启动配置。
 *
 * <p>本配置只描述管理平面自身参数，不包含任何 AP/CP 运行参数：管理面与数据面完全隔离，
 * 管理面限流、线程池、审计容量不足时不能反向影响注册、心跳、推送、同步与 Raft。</p>
 *
 * <p>安全默认值：</p>
 * <ul>
 *   <li>默认监听 {@code 127.0.0.1}，避免管理端口误暴露到公网；生产部署需显式放开到内网/运维网；</li>
 *   <li>令牌规格为空时拒绝一切需要鉴权的请求（默认拒绝，杜绝“未配置即无鉴权”）；</li>
 *   <li>请求体大小默认 256KB，防止大载荷拖垮管理线程池。</li>
 *   <li>审计默认仅内存有界保留；配置 {@code auditLogFile} 后异步追加 JSON Lines 文件（不阻塞管理请求线程）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象；构造时完成校验，配置非法立即抛 {@link IllegalArgumentException}。</p>
 */
public final class AdminServerConfig {
    /** 默认管理监听地址：仅本机回环。 */
    public static final String DEFAULT_HOST = "127.0.0.1";
    /** 默认管理监听端口。 */
    public static final int DEFAULT_PORT = 9091;
    /** 默认管理 HTTP 线程数（独立线程池，不占用 gRPC/推送/同步线程）。 */
    public static final int DEFAULT_WORKER_THREADS = 4;
    /** 默认管理读请求限流速率（每秒令牌数）。 */
    public static final long DEFAULT_REQUEST_RATE_PER_SECOND = 200L;
    /** 默认管理写/维护动作限流速率（每秒令牌数），比读请求更严格。 */
    public static final long DEFAULT_WRITE_RATE_PER_SECOND = 20L;
    /** 默认内存审计日志容量（条数上限）。 */
    public static final int DEFAULT_AUDIT_MAX_ENTRIES = 1_000;
    /** 默认分页大小。 */
    public static final int DEFAULT_PAGE_SIZE = 50;
    /** 默认单页最大条数（强制分页上限）。 */
    public static final int DEFAULT_MAX_PAGE_SIZE = 200;
    /** 默认请求体最大字节数。 */
    public static final int DEFAULT_MAX_BODY_BYTES = 256 * 1024;

    /** 监听地址。 */
    private final String host;
    /** 监听端口；0 表示由内核分配临时端口（测试用）。 */
    private final int port;
    /** 静态 Bearer Token 规格列表，格式 {@code principalId:role:token}。 */
    private final List<String> tokenSpecs;
    /** 管理 HTTP 工作线程数。 */
    private final int workerThreads;
    /** 通用请求限流速率（每秒）。 */
    private final long requestRatePerSecond;
    /** 写请求/维护动作限流速率（每秒）。 */
    private final long writeRatePerSecond;
    /** 审计日志最大保留条数。 */
    private final int auditMaxEntries;
    /** 审计持久化文件路径；null 表示仅使用内存审计日志。 */
    private final String auditLogFile;
    /** 默认分页大小。 */
    private final int defaultPageSize;
    /** 单页最大条数。 */
    private final int maxPageSize;
    /** 请求体最大字节数。 */
    private final int maxBodyBytes;

    private AdminServerConfig(Builder builder) {
        this.host = builder.host;
        this.port = builder.port;
        this.tokenSpecs = Collections.unmodifiableList(new ArrayList<String>(builder.tokenSpecs));
        this.workerThreads = builder.workerThreads;
        this.requestRatePerSecond = builder.requestRatePerSecond;
        this.writeRatePerSecond = builder.writeRatePerSecond;
        this.auditMaxEntries = builder.auditMaxEntries;
        this.auditLogFile = builder.auditLogFile;
        this.defaultPageSize = builder.defaultPageSize;
        this.maxPageSize = builder.maxPageSize;
        this.maxBodyBytes = builder.maxBodyBytes;
    }

    /** @return 配置构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 监听地址 */
    public String host() {
        return host;
    }

    /** @return 监听端口（0 表示临时端口） */
    public int port() {
        return port;
    }

    /** @return 静态 Bearer Token 规格列表（不可变） */
    public List<String> tokenSpecs() {
        return tokenSpecs;
    }

    /** @return 管理 HTTP 工作线程数 */
    public int workerThreads() {
        return workerThreads;
    }

    /** @return 通用请求限流速率（每秒令牌数） */
    public long requestRatePerSecond() {
        return requestRatePerSecond;
    }

    /** @return 写请求/维护动作限流速率（每秒令牌数） */
    public long writeRatePerSecond() {
        return writeRatePerSecond;
    }

    /** @return 审计日志最大保留条数 */
    public int auditMaxEntries() {
        return auditMaxEntries;
    }

    /** @return 审计持久化文件路径；仅内存审计时为 null */
    public String auditLogFile() {
        return auditLogFile;
    }

    /** @return 默认分页大小 */
    public int defaultPageSize() {
        return defaultPageSize;
    }

    /** @return 单页最大条数 */
    public int maxPageSize() {
        return maxPageSize;
    }

    /** @return 请求体最大字节数 */
    public int maxBodyBytes() {
        return maxBodyBytes;
    }

    /**
     * 配置构造器：全部字段带安全默认值，只做最小必要校验，避免启动期出现半合法配置。
     */
    public static final class Builder {
        /** 监听地址，默认 {@link AdminServerConfig#DEFAULT_HOST}。 */
        private String host = DEFAULT_HOST;
        /** 监听端口，默认 {@link AdminServerConfig#DEFAULT_PORT}。 */
        private int port = DEFAULT_PORT;
        /** 静态 Bearer Token 规格，默认空（默认拒绝所有鉴权请求）。 */
        private final List<String> tokenSpecs = new ArrayList<String>();
        /** 工作线程数，默认 {@link AdminServerConfig#DEFAULT_WORKER_THREADS}。 */
        private int workerThreads = DEFAULT_WORKER_THREADS;
        /** 通用限流速率，默认 {@link AdminServerConfig#DEFAULT_REQUEST_RATE_PER_SECOND}。 */
        private long requestRatePerSecond = DEFAULT_REQUEST_RATE_PER_SECOND;
        /** 写请求限流速率，默认 {@link AdminServerConfig#DEFAULT_WRITE_RATE_PER_SECOND}。 */
        private long writeRatePerSecond = DEFAULT_WRITE_RATE_PER_SECOND;
        /** 审计容量，默认 {@link AdminServerConfig#DEFAULT_AUDIT_MAX_ENTRIES}。 */
        private int auditMaxEntries = DEFAULT_AUDIT_MAX_ENTRIES;
        /** 审计持久化文件路径，默认 null（仅内存）。 */
        private String auditLogFile;
        /** 默认分页大小，默认 {@link AdminServerConfig#DEFAULT_PAGE_SIZE}。 */
        private int defaultPageSize = DEFAULT_PAGE_SIZE;
        /** 单页上限，默认 {@link AdminServerConfig#DEFAULT_MAX_PAGE_SIZE}。 */
        private int maxPageSize = DEFAULT_MAX_PAGE_SIZE;
        /** 请求体上限，默认 {@link AdminServerConfig#DEFAULT_MAX_BODY_BYTES}。 */
        private int maxBodyBytes = DEFAULT_MAX_BODY_BYTES;

        private Builder() {
        }

        /** 设置监听地址，不能为空白。 */
        public Builder host(String host) {
            if (host == null || host.trim().isEmpty()) {
                throw new IllegalArgumentException("admin host must not be empty");
            }
            this.host = host.trim();
            return this;
        }

        /** 设置监听端口，范围 0~65535。 */
        public Builder port(int port) {
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("admin port must be between 0 and 65535: " + port);
            }
            this.port = port;
            return this;
        }

        /** 追加一条静态 Bearer Token 规格（{@code principalId:role:token}），不能为空白。 */
        public Builder addTokenSpec(String tokenSpec) {
            if (tokenSpec == null || tokenSpec.trim().isEmpty()) {
                throw new IllegalArgumentException("admin token spec must not be empty");
            }
            this.tokenSpecs.add(tokenSpec.trim());
            return this;
        }

        /** 批量追加令牌规格（允许空列表）。 */
        public Builder tokenSpecs(List<String> specs) {
            if (specs != null) {
                for (String spec : specs) {
                    addTokenSpec(spec);
                }
            }
            return this;
        }

        /** 设置管理 HTTP 工作线程数，必须为正。 */
        public Builder workerThreads(int workerThreads) {
            if (workerThreads <= 0) {
                throw new IllegalArgumentException("admin workerThreads must be positive");
            }
            this.workerThreads = workerThreads;
            return this;
        }

        /** 设置通用请求限流速率（每秒令牌数），必须为正。 */
        public Builder requestRatePerSecond(long requestRatePerSecond) {
            if (requestRatePerSecond <= 0L) {
                throw new IllegalArgumentException("admin requestRatePerSecond must be positive");
            }
            this.requestRatePerSecond = requestRatePerSecond;
            return this;
        }

        /** 设置写请求限流速率（每秒令牌数），必须为正。 */
        public Builder writeRatePerSecond(long writeRatePerSecond) {
            if (writeRatePerSecond <= 0L) {
                throw new IllegalArgumentException("admin writeRatePerSecond must be positive");
            }
            this.writeRatePerSecond = writeRatePerSecond;
            return this;
        }

        /** 设置审计日志容量，必须为正。 */
        public Builder auditMaxEntries(int auditMaxEntries) {
            if (auditMaxEntries <= 0) {
                throw new IllegalArgumentException("admin auditMaxEntries must be positive");
            }
            this.auditMaxEntries = auditMaxEntries;
            return this;
        }

        /** 设置审计持久化文件路径（JSON Lines 追加）；null 表示仅使用内存审计日志。 */
        public Builder auditLogFile(String auditLogFile) {
            if (auditLogFile == null) {
                this.auditLogFile = null;
                return this;
            }
            if (auditLogFile.trim().isEmpty()) {
                throw new IllegalArgumentException("admin auditLogFile must not be empty");
            }
            this.auditLogFile = auditLogFile.trim();
            return this;
        }

        /** 设置默认分页大小，必须为正。 */
        public Builder defaultPageSize(int defaultPageSize) {
            if (defaultPageSize <= 0) {
                throw new IllegalArgumentException("admin defaultPageSize must be positive");
            }
            this.defaultPageSize = defaultPageSize;
            return this;
        }

        /** 设置单页最大条数，必须为正。 */
        public Builder maxPageSize(int maxPageSize) {
            if (maxPageSize <= 0) {
                throw new IllegalArgumentException("admin maxPageSize must be positive");
            }
            this.maxPageSize = maxPageSize;
            return this;
        }

        /** 设置请求体最大字节数，必须为正。 */
        public Builder maxBodyBytes(int maxBodyBytes) {
            if (maxBodyBytes <= 0) {
                throw new IllegalArgumentException("admin maxBodyBytes must be positive");
            }
            this.maxBodyBytes = maxBodyBytes;
            return this;
        }

        /**
         * 构建不可变配置。
         *
         * @return 管理配置
         * @throws IllegalArgumentException 默认分页大小大于最大页大小时
         */
        public AdminServerConfig build() {
            if (defaultPageSize > maxPageSize) {
                throw new IllegalArgumentException("admin defaultPageSize must not exceed maxPageSize");
            }
            return new AdminServerConfig(this);
        }
    }
}

