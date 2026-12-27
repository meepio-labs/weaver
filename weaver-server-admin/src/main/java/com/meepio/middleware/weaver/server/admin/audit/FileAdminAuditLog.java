package com.meepio.middleware.weaver.server.admin.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.runtime.executor.NamedThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 文件持久化审计日志：内存有界索引 + 异步 JSON Lines 追加文件。
 *
 * <p>设计目标：</p>
 * <ul>
 *   <li><b>请求线程非阻塞</b>：{@link #append} 只做内存写入与有界队列 offer，磁盘 IO 全部在独立守护线程
 *       {@code weaver-admin-audit} 完成；队列满时丢弃最旧待写记录并累计 dropped 计数，绝不反压管理请求；</li>
 *   <li><b>可检索</b>：{@link #latest} 委托有界内存日志，语义与 {@link InMemoryAdminAuditLog} 一致；</li>
 *   <li><b>持久留痕</b>：每条记录以一行 JSON 追加写入文件（UTF-8），字段不含明文令牌/Authorization/请求体；
 *       每批 flush + fsync，保证进程崩溃后已写批次可恢复；</li>
 *   <li><b>优雅关闭</b>：{@link #close()} 幂等，停止写线程前排空队列并刷盘，避免已受理审计丢失；</li>
 *   <li><b>失败隔离</b>：磁盘写失败只记录告警与 writeFailures 计数，不抛出到管理请求线程。</li>
 * </ul>
 *
 * <p>文件格式示例（每行一个 JSON 对象）：</p>
 * <pre>
 * {"sequence":1,"timestampMs":1700000000000,"requestId":"...","principalId":"ops","role":"OPERATOR",
 *  "action":"sync.digest-check","httpMethod":"POST","path":"/weaver/admin/v1/sync/digest-check",
 *  "target":"ns/orders/default","reason":"manual repair","confirm":true,"outcome":"SUCCESS",
 *  "errorCode":"OK","message":"accepted","durationMs":3}
 * </pre>
 *
 * <p>线程安全：append/latest/close 并发安全；写线程独占文件写入。</p>
 *
 * @since 0.1.0
 */
public final class FileAdminAuditLog implements AdminAuditLog {
    /** 日志入口。 */
    private static final Logger LOG = LoggerFactory.getLogger(FileAdminAuditLog.class);
    /** 默认待写队列容量。 */
    public static final int DEFAULT_QUEUE_CAPACITY = 4_096;
    /** 单批最大写入条数（批量 drain 减少锁/系统调用开销）。 */
    private static final int MAX_BATCH_SIZE = 128;
    /** 写线程轮询等待毫秒数。 */
    private static final long POLL_TIMEOUT_MS = 200L;
    /** 关闭时等待写线程排空的最长毫秒数。 */
    private static final long CLOSE_JOIN_TIMEOUT_MS = 3_000L;

    /** 审计文件路径。 */
    private final Path file;
    /** 有界内存索引（供 /audit 查询当前进程最近记录）。 */
    private final InMemoryAdminAuditLog memory;
    /** 待落盘记录队列（有界，满时丢弃最旧）。 */
    private final BlockingQueue<AdminAuditRecord> queue;
    /** JSON 序列化器（仅写线程使用）。 */
    private final ObjectMapper mapper = new ObjectMapper();
    /** 文件输出流（仅写线程写入；close 时关闭）。 */
    private final FileOutputStream outputStream;
    /** 带缓冲的 UTF-8 写入器（仅写线程使用）。 */
    private final BufferedWriter writer;
    /** 异步写线程（守护线程）。 */
    private final Thread writerThread;
    /** 关闭幂等标记。 */
    private final AtomicBoolean closed = new AtomicBoolean(false);
    /** 队满丢弃累计条数。 */
    private final AtomicLong droppedRecords = new AtomicLong(0L);
    /** 文件写失败累计批次/条数（按批次计数）。 */
    private final AtomicLong writeFailures = new AtomicLong(0L);

    /**
     * 使用默认队列容量构造文件审计日志并立即启动异步写线程。
     *
     * @param file       审计文件路径，不能为空；父目录不存在会自动创建
     * @param maxEntries 内存索引最大保留条数，必须为正
     */
    public FileAdminAuditLog(Path file, int maxEntries) {
        this(file, maxEntries, DEFAULT_QUEUE_CAPACITY);
    }

    /**
     * 构造文件审计日志并立即启动异步写线程。
     *
     * <p>打开文件失败会抛出 {@link IllegalStateException}，避免管理面以“配置了文件审计却实际不落盘”的
     * 状态静默启动。文件权限在 POSIX 文件系统上尽力收敛为 0600。</p>
     *
     * @param file          审计文件路径，不能为空
     * @param maxEntries    内存索引最大保留条数，必须为正
     * @param queueCapacity 待写队列容量，必须为正
     */
    public FileAdminAuditLog(Path file, int maxEntries, int queueCapacity) {
        this.file = Objects.requireNonNull(file, "file");
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        this.memory = new InMemoryAdminAuditLog(maxEntries);
        this.queue = new ArrayBlockingQueue<AdminAuditRecord>(queueCapacity);
        try {
            Path parent = file.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            boolean created = !Files.exists(file);
            this.outputStream = new FileOutputStream(file.toFile(), true);
            if (created) {
                restrictPermissions(file);
            }
            this.writer = new BufferedWriter(new OutputStreamWriter(outputStream, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("failed to open admin audit log file " + file, e);
        }
        this.writerThread = new NamedThreadFactory("weaver-admin-audit", true).newThread(new Runnable() {
            @Override
            public void run() {
                runWriter();
            }
        });
        this.writerThread.start();
    }

    /**
     * 追加一条审计记录：同步写内存索引，非阻塞入队等待落盘。
     *
     * <p>队列满时丢弃最旧一条再尝试入队，并累计 droppedRecords；不会阻塞调用线程。</p>
     *
     * @param record 审计记录，不能为空
     */
    @Override
    public void append(AdminAuditRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("record must not be null");
        }
        memory.append(record);
        if (closed.get()) {
            return;
        }
        if (!queue.offer(record)) {
            // 队列已满：淘汰最旧待写记录，保证最新审计优先落盘且不反压请求线程。
            if (queue.poll() != null) {
                droppedRecords.incrementAndGet();
            }
            if (!queue.offer(record)) {
                droppedRecords.incrementAndGet();
            }
        }
    }

    /**
     * 查询当前进程最近审计记录（委托内存索引，按时间倒序）。
     *
     * @param limit 最大返回条数，必须为正
     * @return 审计记录列表，永不为 null
     */
    @Override
    public List<AdminAuditRecord> latest(int limit) {
        return memory.latest(limit);
    }

    /**
     * 关闭文件审计日志：停止接收新记录、通知写线程排空队列并 join（有界等待），最后关闭文件。
     *
     * <p>幂等：重复调用无效果。若等待超时，写线程仍会在后台尽力排空剩余记录并关闭文件。</p>
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        writerThread.interrupt();
        try {
            writerThread.join(CLOSE_JOIN_TIMEOUT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** @return 审计文件路径 */
    public Path file() {
        return file;
    }

    /** @return 因队列满被丢弃的待落盘记录累计条数 */
    public long droppedRecords() {
        return droppedRecords.get();
    }

    /** @return 文件写失败累计批次数 */
    public long writeFailures() {
        return writeFailures.get();
    }

    /** @return 写线程是否仍在运行 */
    public boolean isWriterAlive() {
        return writerThread.isAlive();
    }

    /** 异步写线程主循环：批量取队列 → 序列化写行 → flush+fsync；关闭时排空剩余记录。 */
    private void runWriter() {
        try {
            while (!closed.get() || !queue.isEmpty()) {
                AdminAuditRecord first;
                try {
                    first = queue.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    if (closed.get()) {
                        break;
                    }
                    continue;
                }
                if (first == null) {
                    continue;
                }
                List<AdminAuditRecord> batch = new ArrayList<AdminAuditRecord>(MAX_BATCH_SIZE);
                batch.add(first);
                queue.drainTo(batch, MAX_BATCH_SIZE - 1);
                writeBatch(batch);
            }
        } finally {
            // 关闭前兜底排空队列，保证已受理记录尽量落盘。
            List<AdminAuditRecord> remaining = new ArrayList<AdminAuditRecord>();
            queue.drainTo(remaining);
            if (!remaining.isEmpty()) {
                writeBatch(remaining);
            }
            closeWriterQuietly();
        }
    }

    /** 写入一批记录并 flush + fsync；IO 异常只记录告警与计数，不抛出。 */
    private void writeBatch(List<AdminAuditRecord> batch) {
        try {
            for (AdminAuditRecord record : batch) {
                writer.write(toJson(record));
                writer.newLine();
            }
            writer.flush();
            // 审计合规要求较高：每批 flush 后 fsync，确保操作系统崩溃也不丢已写批次。
            outputStream.getFD().sync();
        } catch (IOException e) {
            writeFailures.incrementAndGet();
            LOG.warn("failed to persist {} admin audit record(s) to {}", batch.size(), file, e);
        }
    }

    /** 把审计记录序列化为单行 JSON。 */
    private String toJson(AdminAuditRecord record) throws IOException {
        ObjectNode node = mapper.createObjectNode();
        node.put("sequence", record.sequence());
        node.put("timestampMs", record.timestampMs());
        node.put("requestId", nullToEmpty(record.requestId()));
        node.put("principalId", nullToEmpty(record.principalId()));
        node.put("role", nullToEmpty(record.role()));
        node.put("action", nullToEmpty(record.action()));
        node.put("httpMethod", nullToEmpty(record.httpMethod()));
        node.put("path", nullToEmpty(record.path()));
        node.put("target", nullToEmpty(record.target()));
        node.put("reason", nullToEmpty(record.reason()));
        node.put("confirm", record.confirm());
        node.put("outcome", record.outcome() == null ? "" : record.outcome().name());
        node.put("errorCode", nullToEmpty(record.errorCode()));
        node.put("message", nullToEmpty(record.message()));
        node.put("durationMs", record.durationMs());
        return mapper.writeValueAsString(node);
    }

    /** 关闭底层写入器与文件流，异常忽略（关闭失败只影响资源释放）。 */
    private void closeWriterQuietly() {
        try {
            writer.flush();
        } catch (IOException ignored) {
            // 关闭阶段 flush 失败不覆盖主流程异常，也不阻塞退出。
        }
        try {
            writer.close();
        } catch (IOException ignored) {
            // 同上。
        }
    }

    /** 尽力把审计文件权限收敛为 0600（POSIX 文件系统）。 */
    private static void restrictPermissions(Path path) {
        try {
            Set<PosixFilePermission> permissions = PosixFilePermissions.fromString("rw-------");
            Files.setPosixFilePermissions(path, permissions);
        } catch (UnsupportedOperationException ignored) {
            // 非 POSIX 文件系统沿用平台默认权限。
        } catch (IOException ignored) {
            // 权限收紧失败不阻断审计写入。
        }
    }

    /** null 归一为空串。 */
    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
