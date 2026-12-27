package com.meepio.middleware.weaver.server.admin.audit;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.auth.AdminPrincipal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 管理面审计记录器：集中处理审计序号分配、未认证占位符、耗时计算与“审计失败不影响请求”的兜底。
 *
 * <p>设计约束（§12.4）：写操作与受控动作必须留存审计，审计字段包含操作人、角色、动作、目标、
 * 操作原因、是否二次确认、结果、错误码与 {@code requestId}。把这些共性逻辑收敛到本类，
 * 避免每个路由各自拼装记录导致字段口径漂移。</p>
 *
 * <p>失败隔离：审计日志属于旁路能力，{@link AdminAuditLog#append(AdminAuditRecord)} 抛出异常时
 * 只记录告警日志，不向调用方抛出，保证“审计存储故障不阻断管理请求、更不阻断数据面”。</p>
 *
 * <p>线程安全：序号使用 {@link AtomicLong} 分配；时间读取走注入的 {@link Clock}；
 * 审计日志本身的线程安全由 {@link AdminAuditLog} 实现保证。</p>
 *
 * @since 0.1.0
 */
public final class AdminAuditRecorder {
    /** 日志记录器。 */
    private static final Logger LOG = LoggerFactory.getLogger(AdminAuditRecorder.class);

    /** 未认证/未知字段占位符，避免审计记录中出现 null 或空串难以检索。 */
    private static final String PLACEHOLDER = "-";

    /** 审计日志存储端口。 */
    private final AdminAuditLog auditLog;

    /** 注入时钟：用于生成审计时间戳与计算请求耗时。 */
    private final Clock clock;

    /** 审计记录本地单调序号（仅用于审计展示排序，不跨节点比较）。 */
    private final AtomicLong sequence = new AtomicLong(0L);

    /**
     * 构造审计记录器。
     *
     * @param auditLog 审计日志存储端口，不能为空
     * @param clock    注入时钟，不能为空
     */
    public AdminAuditRecorder(AdminAuditLog auditLog, Clock clock) {
        this.auditLog = Objects.requireNonNull(auditLog, "auditLog");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * 追加一条审计记录并返回生成的不可变记录。
     *
     * <p>关键流程：</p>
     * <ol>
     *   <li>读取注入时钟当前时间作为 {@code timestampMs}；</li>
     *   <li>用当前时间减去请求开始时间得到非负耗时；</li>
     *   <li>分配本地递增序号；</li>
     *   <li>对未认证主体、空字符串字段做统一占位归一化；</li>
     *   <li>调用审计日志存储，异常被捕获并降级为告警日志。</li>
     * </ol>
     *
     * @param requestId   请求标识，可为 null（归一化为占位符）
     * @param principal   已认证主体；认证失败或未认证时为 null
     * @param action      动作名，不能为空（例如 CP 操作名或同步动作名）
     * @param httpMethod  HTTP 方法
     * @param path        请求路径
     * @param target      操作目标描述（服务键、命名空间等），可为空串
     * @param reason      操作原因，可为空串
     * @param confirm     是否完成二次确认
     * @param outcome     审计结果（SUCCESS / FAILURE / DENIED）
     * @param errorCode   业务错误码；成功时为 {@link ErrorCode#OK}
     * @param message     结果说明，可为空串
     * @param startedAtMs 请求开始时间（与 {@link Clock#currentTimeMillis()} 同源）
     * @return 已生成的审计记录
     */
    public AdminAuditRecord record(String requestId, AdminPrincipal principal, String action, String httpMethod,
                                   String path, String target, String reason, boolean confirm,
                                   AdminAuditRecord.Outcome outcome, ErrorCode errorCode, String message,
                                   long startedAtMs) {
        long nowMs = clock.currentTimeMillis();
        // 防御性处理：时钟被回拨或请求开始的毫秒精度截断时，耗时不能为负。
        long durationMs = Math.max(0L, nowMs - startedAtMs);
        long seq = sequence.incrementAndGet();
        AdminAuditRecord record = new AdminAuditRecord(
                seq,
                nowMs,
                normalize(requestId),
                principal == null ? PLACEHOLDER : Defaults.text(principal.principalId(), PLACEHOLDER),
                principal == null ? PLACEHOLDER : principal.role().name(),
                Defaults.text(action, PLACEHOLDER),
                Defaults.text(httpMethod, PLACEHOLDER),
                Defaults.text(path, PLACEHOLDER),
                Defaults.text(target, ""),
                Defaults.text(reason, ""),
                confirm,
                outcome == null ? AdminAuditRecord.Outcome.FAILURE : outcome,
                errorCode == null ? ErrorCode.OK.name() : errorCode.name(),
                Defaults.text(message, ""),
                durationMs);
        try {
            auditLog.append(record);
        } catch (RuntimeException e) {
            // 审计是旁路能力：存储异常不能向上传播影响管理请求。
            LOG.warn("failed to append admin audit record, requestId={}, action={}", record.requestId(), record.action(), e);
        }
        return record;
    }

    /**
     * 把可空的标识类文本归一化为占位符；空白字符串同样视作缺失。
     *
     * @param value 原始文本
     * @return 非空文本或 {@link #PLACEHOLDER}
     */
    private static String normalize(String value) {
        return Defaults.text(value, PLACEHOLDER);
    }

    /**
     * 文本归一化工具：集中处理 null 与空白判断，避免重复分支。
     */
    private static final class Defaults {
        /** 工具类禁止实例化。 */
        private Defaults() {
        }

        /**
         * 返回去除首尾空白后的文本；null 或空白则返回默认值。
         *
         * @param value        原始文本
         * @param defaultValue 默认值
         * @return 归一化后的非空文本
         */
        private static String text(String value, String defaultValue) {
            if (value == null) {
                return defaultValue;
            }
            String trimmed = value.trim();
            return trimmed.isEmpty() ? defaultValue : trimmed;
        }
    }
}
