package com.meepio.middleware.weaver.cp.raft.storage;

import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.conf.ConfigurationEntry;
import com.alipay.sofa.jraft.conf.ConfigurationManager;
import com.alipay.sofa.jraft.entity.EnumOutter;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.LogId;
import com.alipay.sofa.jraft.entity.codec.DefaultLogEntryCodecFactory;
import com.alipay.sofa.jraft.entity.codec.LogEntryCodecFactory;
import com.alipay.sofa.jraft.entity.codec.LogEntryDecoder;
import com.alipay.sofa.jraft.entity.codec.LogEntryEncoder;
import com.alipay.sofa.jraft.option.LogStorageOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.storage.LogStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 纯 Java 文件日志存储：为 JRaft 提供不依赖 RocksDB 本地库的 {@link LogStorage} 实现。
 *
 * <p>背景：JRaft 1.3.x 默认仅内置基于 RocksDB 的日志存储，而 Weaver 的部署基线要求
 * 不引入本地 JNI 依赖（离线构建与容器镜像体积、跨平台兼容）。本实现用“顺序追加文件 + 内存索引”
 * 替代 RocksDB，对外严格满足 JRaft {@link LogStorage} 契约。</p>
 *
 * <p>存储格式（{@code raft-log.dat}，大端序）：</p>
 * <pre>
 *   +-----------+--------------+--------------+---------------------+
 *   | magic(4B) | index(8B)    | length(4B)   | payload(length B)   |
 *   +-----------+--------------+--------------+---------------------+
 * </pre>
 * <p>其中 payload 为 JRaft {@link LogEntryEncoder} 编码结果（包含条目类型、任期、索引、数据与校验信息）。
 * 启动时顺序扫描文件重建 {@link NavigableMap} 索引；文件尾部残缺/损坏记录（如写入途中宕机）会被截断丢弃，
 * 只保留从头开始连续合法的前缀，避免半条记录污染状态机。</p>
 *
 * <p>写路径：所有修改（append/truncate/reset）由 {@link #writeLock} 串行化；截断与重置会通过临时文件
 * 全量重写并原子替换，保证不会出现“原地重写一半导致原日志丢失”的窗口。读路径（getEntry/getTerm）
 * 通过 {@link ConcurrentSkipListMap} 无锁并发读取，适配 JRaft 复制线程与状态机线程并发访问。</p>
 *
 * <p>规模与持久化取舍：日志条目同时保留在内存中以降低读取延迟（与 JRaft 官方测试用 MemoryLogStorage 相同思路）；
 * CP 侧日志在快照完成后会被 {@code truncatePrefix} 回收，内存占用随快照周期有界。
 * 若后续 CP 日志量显著增长，可在不改变接口的前提下替换为分段文件+mmap 索引实现。</p>
 */
public final class FileLogStorage implements LogStorage {
    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(FileLogStorage.class);
    /** 日志文件名（固定位于 JRaft logUri 目录下）。 */
    public static final String LOG_FILE_NAME = "raft-log.dat";
    /** 记录魔数：ASCII "WLOG"，用于识别记录边界与损坏数据。 */
    private static final int RECORD_MAGIC = 0x574C4F47;
    /** 单条记录头长度：magic(4) + index(8) + length(4)。 */
    private static final int RECORD_HEADER_BYTES = 16;
    /** 单条记录 payload 上限（64MB），防止损坏的长度字段导致巨量内存分配。 */
    private static final int MAX_RECORD_BYTES = 64 * 1024 * 1024;

    /** 存储目录（构造时传入）。 */
    private final Path directory;
    /** 日志文件路径。 */
    private final Path logFile;
    /** 内存索引：key 为日志索引，value 为已编码的 LogEntry 字节（有序、线程安全读）。 */
    private final NavigableMap<Long, byte[]> entries = new ConcurrentSkipListMap<Long, byte[]>();
    /** 写路径互斥锁：串行化 append/truncate/reset/rewrite。 */
    private final ReentrantLock writeLock = new ReentrantLock();
    /** 当前文件通道（init 成功到 shutdown 之间有效）。 */
    private FileChannel channel;
    /** 日志编码器（由 JRaft 通过 LogStorageOptions 注入）。 */
    private LogEntryEncoder encoder;
    /** 日志解码器（由 JRaft 通过 LogStorageOptions 注入）。 */
    private LogEntryDecoder decoder;
    /** 是否在每次追加后强制刷盘（由 RaftOptions.sync 控制）。 */
    private boolean syncOnAppend;
    /** 当前保留的最小日志索引；空日志时仍用于表达“从哪个索引开始”，语义对齐 RocksDB 实现。 */
    private volatile long firstLogIndex = 1L;
    /** 是否已初始化（尚未初始化或已关闭时拒绝读写）。 */
    private volatile boolean initialized;

    /**
     * 构造文件日志存储（不打开文件，必须调用 {@link #init(LogStorageOptions)} 后才可用）。
     *
     * @param path        JRaft logUri 指定的目录
     * @param raftOptions Raft 选项，可为 null（null 时按不强制刷盘处理）
     */
    public FileLogStorage(String path, RaftOptions raftOptions) {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException("log storage path must not be empty");
        }
        this.directory = Paths.get(path);
        this.logFile = directory.resolve(LOG_FILE_NAME);
        this.syncOnAppend = raftOptions != null && raftOptions.isSync();
    }

    /**
     * 初始化日志存储：准备目录、注入编解码器并加载已有日志。
     *
     * <p>加载过程中只承认从头开始校验通过的连续前缀记录；遇到文件尾残缺或损坏记录时，
     * 将文件截断到最后一个合法记录之后，避免后续追加内容接在脏数据后面。</p>
     *
     * @param opts 日志存储选项（含编解码器工厂）
     * @return true 表示初始化成功
     */
    @Override
    public boolean init(LogStorageOptions opts) {
        Objects.requireNonNull(opts, "LogStorageOptions");
        writeLock.lock();
        try {
            LogEntryCodecFactory codecFactory = opts.getLogEntryCodecFactory();
            if (codecFactory == null) {
                codecFactory = DefaultLogEntryCodecFactory.getInstance();
            }
            this.encoder = codecFactory.encoder();
            this.decoder = codecFactory.decoder();

            Files.createDirectories(directory);
            this.channel = FileChannel.open(logFile, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            loadExistingEntries();
            // 对齐 RocksDB 实现：把日志中已持久化的配置条目重新灌入 ConfigurationManager，
            // 否则节点重启后 JRaft 读取不到历史配置，会以空配置初始化且无法参与选主。
            loadConfigurationsFromEntries(opts.getConfigurationManager());
            this.initialized = true;
            LOGGER.info("file log storage initialized: file={} entries={} firstIndex={} lastIndex={}",
                    logFile, entries.size(), getFirstLogIndex(), getLastLogIndex());
            return true;
        } catch (Exception e) {
            LOGGER.error("failed to initialize file log storage at {}", logFile, e);
            closeChannelQuietly();
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 关闭日志存储：释放文件通道。
     *
     * <p>幂等：可重复调用；关闭后实例不再接受读写。</p>
     */
    @Override
    public void shutdown() {
        writeLock.lock();
        try {
            initialized = false;
            closeChannelQuietly();
            LOGGER.info("file log storage shut down: file={}", logFile);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 返回当前保留的第一条日志索引。
     *
     * <p>对齐 JRaft RocksDB 实现：日志为空时返回 1（或最近一次 truncatePrefix/reset 设定的水位），
     * 非空时返回最小实际索引。</p>
     */
    @Override
    public long getFirstLogIndex() {
        Map.Entry<Long, byte[]> first = entries.firstEntry();
        if (first == null) {
            return firstLogIndex;
        }
        return Math.max(firstLogIndex, first.getKey());
    }

    /** @return 最后一条日志索引；日志为空时返回 0 */
    @Override
    public long getLastLogIndex() {
        Map.Entry<Long, byte[]> last = entries.lastEntry();
        return last == null ? 0L : last.getKey();
    }

    /**
     * 读取指定索引的日志条目。
     *
     * @param index 日志索引
     * @return 解码后的日志条目；不存在或解码失败/校验损坏时返回 null
     */
    @Override
    public LogEntry getEntry(long index) {
        if (index <= 0L) {
            return null;
        }
        byte[] payload = entries.get(index);
        if (payload == null) {
            return null;
        }
        return decodeEntry(payload);
    }

    /**
     * 读取指定索引对应日志的任期。
     *
     * <p>对齐 JRaft 契约：索引 0 返回 0；条目不存在或损坏返回 0。</p>
     */
    @Override
    public long getTerm(long index) {
        if (index == 0L) {
            return 0L;
        }
        LogEntry entry = getEntry(index);
        if (entry == null || entry.getId() == null) {
            return 0L;
        }
        return entry.getId().getTerm();
    }

    /**
     * 追加单条日志（供 JRaft 内部部分路径调用）。
     *
     * @param entry 日志条目，不能为空且必须带 LogId
     * @return true 表示追加成功并已写入文件
     */
    @Override
    public boolean appendEntry(LogEntry entry) {
        if (entry == null || entry.getId() == null) {
            return false;
        }
        writeLock.lock();
        try {
            ensureInitialized();
            byte[] payload = encodeEntry(entry);
            if (payload == null) {
                return false;
            }
            return appendPayloadLocked(entry.getId().getIndex(), payload);
        } catch (IOException e) {
            LOGGER.error("failed to append log entry at index={}", entry.getId().getIndex(), e);
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 批量追加日志：JRaft 日志复制与领导提交的主路径。
     *
     * <p>返回值语义对齐 RocksDB 实现：返回本次实际成功追加的条数；
     * 上层 LogManager 会把“返回值 != 入参条数”判定为 EIO 关键错误。</p>
     *
     * <p>实现先一次性把全部记录拼接到单个缓冲区再写入文件，减少系统调用次数；
     * 文件写入成功后才会把全部记录放入内存索引。若写入或刷盘中途失败，会尝试把文件截断回
     * 本次追加前的长度并返回 0，保证“返回失败时磁盘与内存索引都不包含半条/部分批次记录”。</p>
     *
     * @param logEntries 待追加日志列表
     * @return 成功追加的条数
     */
    @Override
    public int appendEntries(java.util.List<LogEntry> logEntries) {
        if (logEntries == null || logEntries.isEmpty()) {
            return 0;
        }
        writeLock.lock();
        try {
            ensureInitialized();
            // 先编码全部条目，任一编码失败都不写入任何记录，保持批量追加的原子性。
            long[] indexes = new long[logEntries.size()];
            byte[][] payloads = new byte[logEntries.size()][];
            int totalBytes = 0;
            for (int i = 0; i < logEntries.size(); i++) {
                LogEntry entry = logEntries.get(i);
                if (entry == null || entry.getId() == null) {
                    return 0;
                }
                byte[] payload = encodeEntry(entry);
                if (payload == null) {
                    return 0;
                }
                indexes[i] = entry.getId().getIndex();
                payloads[i] = payload;
                totalBytes += RECORD_HEADER_BYTES + payload.length;
            }
            ByteBuffer buffer = ByteBuffer.allocate(totalBytes).order(ByteOrder.BIG_ENDIAN);
            for (int i = 0; i < payloads.length; i++) {
                putRecord(buffer, indexes[i], payloads[i]);
            }
            buffer.flip();
            long startPosition = channel.position();
            try {
                writeFully(channel, buffer);
                if (syncOnAppend) {
                    channel.force(false);
                }
                // 文件写入成功后再更新内存索引，保证内存索引不会超前于持久化文件。
                for (int i = 0; i < payloads.length; i++) {
                    entries.put(indexes[i], payloads[i]);
                }
            } catch (IOException writeError) {
                // 写入/刷盘失败：回滚文件到追加前位置，避免重启后加载出“已返回失败但实际落盘”的半批记录。
                rollbackToPosition(startPosition, writeError);
                throw writeError;
            }
            return payloads.length;
        } catch (IOException e) {
            LOGGER.error("failed to append {} log entries", logEntries.size(), e);
            return 0;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 截断前缀：删除索引小于 {@code firstIndexKept} 的全部日志（快照完成后回收日志空间）。
     *
     * @param firstIndexKept 需要保留的第一条日志索引（含）
     * @return true 表示操作成功（无需删除时也返回 true）
     */
    @Override
    public boolean truncatePrefix(long firstIndexKept) {
        if (firstIndexKept <= 0L) {
            return false;
        }
        writeLock.lock();
        try {
            ensureInitialized();
            if (firstIndexKept <= firstLogIndex) {
                return true;
            }
            entries.headMap(firstIndexKept, false).clear();
            firstLogIndex = firstIndexKept;
            rewriteFileLocked();
            return true;
        } catch (IOException e) {
            LOGGER.error("failed to truncate log prefix at firstIndexKept={}", firstIndexKept, e);
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 截断后缀：删除索引大于 {@code lastIndexKept} 的全部日志（Leader 冲突覆盖 / 日志回滚）。
     *
     * @param lastIndexKept 需要保留的最后一条日志索引（含）
     * @return true 表示操作成功
     */
    @Override
    public boolean truncateSuffix(long lastIndexKept) {
        writeLock.lock();
        try {
            ensureInitialized();
            if (entries.isEmpty()) {
                return true;
            }
            if (lastIndexKept <= 0L) {
                entries.clear();
            } else {
                entries.tailMap(lastIndexKept, false).clear();
            }
            rewriteFileLocked();
            return true;
        } catch (IOException e) {
            LOGGER.error("failed to truncate log suffix at lastIndexKept={}", lastIndexKept, e);
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 重置日志存储：清空全部日志，并把日志起点重置为 {@code nextLogIndex}。
     *
     * <p>语义对齐 JRaft RocksDB 实现：</p>
     * <ol>
     *   <li>若重置前存在索引为 {@code nextLogIndex} 的条目，则保留该条目并重新作为唯一日志写入；</li>
     *   <li>否则构造一条 {@code ENTRY_TYPE_NO_OP} 占位条目（term=0）写入，保证日志序列从该索引连续；</li>
     *   <li>第一条日志索引更新为 {@code nextLogIndex}。</li>
     * </ol>
     *
     * @param nextLogIndex 新的日志起始索引，必须大于 0
     * @return true 表示重置成功
     */
    @Override
    public boolean reset(long nextLogIndex) {
        if (nextLogIndex <= 0L) {
            throw new IllegalArgumentException("Invalid next log index: " + nextLogIndex);
        }
        writeLock.lock();
        try {
            ensureInitialized();
            // 重置前先取出该索引条目（若存在且可正常解码），作为重置后的第一条日志保留。
            byte[] retained = entries.get(nextLogIndex);
            LogEntry retainedEntry = retained == null ? null : decodeEntry(retained);
            if (retainedEntry == null || retainedEntry.isCorrupted()) {
                // 条目缺失或损坏：按 RocksDB 语义写入 NO_OP 占位条目，避免日志序列出现空洞。
                retainedEntry = new LogEntry(EnumOutter.EntryType.ENTRY_TYPE_NO_OP);
                retainedEntry.setId(new LogId(nextLogIndex, 0L));
                retained = encodeEntry(retainedEntry);
                if (retained == null) {
                    return false;
                }
            }
            entries.clear();
            firstLogIndex = nextLogIndex;
            entries.put(nextLogIndex, retained);
            rewriteFileLocked();
            return true;
        } catch (IOException e) {
            LOGGER.error("failed to reset log storage to nextLogIndex={}", nextLogIndex, e);
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /** @return 当前内存索引中的日志条数（仅用于测试与监控） */
    public int entryCount() {
        return entries.size();
    }

    /** @return 日志文件路径（仅用于测试与诊断） */
    public Path logFile() {
        return logFile;
    }

    // =========================================================================
    // 内部实现
    // =========================================================================

    /** 顺序扫描日志文件重建内存索引；遇到残缺/损坏尾部时截断文件到最后一个合法记录。 */
    private void loadExistingEntries() throws IOException {
        entries.clear();
        long validPosition = 0L;
        long fileSize = channel.size();
        channel.position(0L);
        ByteBuffer header = ByteBuffer.allocate(RECORD_HEADER_BYTES).order(ByteOrder.BIG_ENDIAN);
        while (true) {
            header.clear();
            int headerRead = readUpTo(channel, header);
            if (headerRead == 0) {
                // 正常到达文件末尾。
                break;
            }
            if (headerRead < RECORD_HEADER_BYTES) {
                LOGGER.warn("truncated log record header at offset={}, keep valid prefix {}",
                        validPosition, validPosition);
                break;
            }
            header.flip();
            int magic = header.getInt();
            long index = header.getLong();
            int length = header.getInt();
            if (magic != RECORD_MAGIC || index <= 0L || length < 0 || length > MAX_RECORD_BYTES) {
                LOGGER.warn("corrupted log record header at offset={}, magic={}, index={}, length={}",
                        validPosition, magic, index, length);
                break;
            }
            if (channel.position() + length > fileSize) {
                LOGGER.warn("truncated log record payload at offset={}, index={}, length={}",
                        validPosition, index, length);
                break;
            }
            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
            if (readUpTo(channel, payloadBuffer) != length) {
                LOGGER.warn("unexpected EOF while reading log payload at offset={}", validPosition);
                break;
            }
            byte[] payload = payloadBuffer.array();
            // 解码校验：损坏的条目不允许进入索引，否则 JRaft 恢复时会读到坏日志。
            if (decodeEntry(payload) == null) {
                LOGGER.warn("corrupted log record payload at offset={}, index={}", validPosition, index);
                break;
            }
            entries.put(index, payload);
            validPosition = channel.position();
        }
        if (validPosition < fileSize) {
            channel.truncate(validPosition);
            LOGGER.warn("truncated file log tail: {} -> {} bytes", fileSize, validPosition);
        }
        channel.position(validPosition);
        Map.Entry<Long, byte[]> first = entries.firstEntry();
        firstLogIndex = first == null ? 1L : first.getKey();
    }

    /**
     * 从已加载的日志条目中恢复集群配置（与 JRaft RocksDB 实现初始化阶段的配置加载语义一致）。
     *
     * <p>JRaft 会把集群配置作为 {@code ENTRY_TYPE_CONFIGURATION} 日志条目持久化。节点重启时，
     * {@code NodeImpl} 不会直接从初始配置推断成员，而是通过 {@link ConfigurationManager} 读取日志中的
     * 最新配置。因此自定义 {@link LogStorage} 必须在 {@code init} 阶段按索引升序将这些配置条目
     * 重新加入 {@code configurationManager}，否则节点会以空配置启动、无法选主。</p>
     *
     * @param configManager JRaft 注入的配置管理器，可为 null（例如单元测试直接 {@code init(null)} 之外场景）
     */
    private void loadConfigurationsFromEntries(ConfigurationManager configManager) {
        if (configManager == null) {
            return;
        }
        for (Map.Entry<Long, byte[]> item : entries.entrySet()) {
            LogEntry entry = decodeEntry(item.getValue());
            if (entry == null || entry.getId() == null) {
                continue;
            }
            if (entry.getType() != EnumOutter.EntryType.ENTRY_TYPE_CONFIGURATION) {
                continue;
            }
            // 重建配置条目：主配置与联合配置（oldPeers 非空时）分别还原，保持 JRaft 配置变更语义。
            ConfigurationEntry confEntry = new ConfigurationEntry();
            confEntry.setId(new LogId(entry.getId().getIndex(), entry.getId().getTerm()));
            confEntry.setConf(new Configuration(entry.getPeers(), entry.getLearners()));
            if (entry.getOldPeers() != null) {
                confEntry.setOldConf(new Configuration(entry.getOldPeers(), entry.getOldLearners()));
            }
            configManager.add(confEntry);
        }
    }

    /** 把单条记录追加到文件并更新内存索引（调用方必须持有 writeLock）。 */
    private boolean appendPayloadLocked(long index, byte[] payload) throws IOException {
        ByteBuffer record = ByteBuffer.allocate(RECORD_HEADER_BYTES + payload.length).order(ByteOrder.BIG_ENDIAN);
        putRecord(record, index, payload);
        record.flip();
        long startPosition = channel.position();
        try {
            writeFully(channel, record);
            if (syncOnAppend) {
                channel.force(false);
            }
        } catch (IOException writeError) {
            rollbackToPosition(startPosition, writeError);
            throw writeError;
        }
        entries.put(index, payload);
        return true;
    }

    /**
     * 写失败后把文件回滚到写入前位置（调用方必须持有 writeLock）。
     *
     * <p>回滚本身也可能失败（例如磁盘故障），此处只记录告警而不覆盖原始写异常；
     * 重启加载日志时会按记录长度与校验自动截断损坏尾部，仍可恢复到合法前缀。</p>
     *
     * @param position    写入前文件位置
     * @param cause       触发回滚的写异常
     */
    private void rollbackToPosition(long position, IOException cause) {
        try {
            channel.truncate(position);
            channel.position(position);
        } catch (IOException rollbackError) {
            LOGGER.warn("failed to rollback log file to position={} after write failure",
                    position, rollbackError);
            cause.addSuppressed(rollbackError);
        }
    }

    /** 把全部内存索引条目写入临时文件后原子替换原文件，再重新打开通道（调用方必须持有 writeLock）。 */
    private void rewriteFileLocked() throws IOException {
        Path tempFile = directory.resolve(LOG_FILE_NAME + ".tmp");
        try (FileChannel out = FileChannel.open(tempFile, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            for (Map.Entry<Long, byte[]> entry : entries.entrySet()) {
                byte[] payload = entry.getValue();
                ByteBuffer record = ByteBuffer.allocate(RECORD_HEADER_BYTES + payload.length)
                        .order(ByteOrder.BIG_ENDIAN);
                putRecord(record, entry.getKey(), payload);
                record.flip();
                writeFully(out, record);
            }
            out.force(false);
        }
        closeChannelQuietly();
        try {
            Files.move(tempFile, logFile, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tempFile, logFile, StandardCopyOption.REPLACE_EXISTING);
        }
        this.channel = FileChannel.open(logFile, StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE);
        this.channel.position(this.channel.size());
    }

    /** 把一条记录头与 payload 写入缓冲区。 */
    private static void putRecord(ByteBuffer buffer, long index, byte[] payload) {
        buffer.putInt(RECORD_MAGIC);
        buffer.putLong(index);
        buffer.putInt(payload.length);
        buffer.put(payload);
    }

    /** 编码日志条目；编码失败返回 null。 */
    private byte[] encodeEntry(LogEntry entry) {
        try {
            return encoder.encode(entry);
        } catch (RuntimeException e) {
            LOGGER.error("failed to encode log entry at index={}",
                    entry.getId() == null ? null : entry.getId().getIndex(), e);
            return null;
        }
    }

    /** 解码日志条目；解码失败或校验损坏返回 null。 */
    private LogEntry decodeEntry(byte[] payload) {
        try {
            LogEntry entry = decoder.decode(payload);
            if (entry == null || entry.isCorrupted() || entry.getId() == null) {
                return null;
            }
            return entry;
        } catch (RuntimeException e) {
            LOGGER.error("failed to decode log entry payload", e);
            return null;
        }
    }

    /** 循环写满缓冲区（处理 FileChannel 部分写）。 */
    private static void writeFully(FileChannel target, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            target.write(buffer);
        }
    }

    /** 尽量读满缓冲区；返回实际读取字节数（0 表示到达 EOF）。 */
    private static int readUpTo(FileChannel source, ByteBuffer buffer) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int read = source.read(buffer);
            if (read < 0) {
                break;
            }
            total += read;
        }
        return total;
    }

    /** 校验已初始化，否则抛出明确异常。 */
    private void ensureInitialized() {
        if (!initialized || channel == null || encoder == null || decoder == null) {
            throw new IllegalStateException("file log storage is not initialized: " + logFile);
        }
    }

    /** 安静关闭通道，忽略关闭异常。 */
    private void closeChannelQuietly() {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException e) {
                LOGGER.warn("failed to close file log channel: {}", logFile, e);
            } finally {
                channel = null;
            }
        }
    }
}
