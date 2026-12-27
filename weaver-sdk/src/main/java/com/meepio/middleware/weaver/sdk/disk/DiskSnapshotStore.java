package com.meepio.middleware.weaver.sdk.disk;

import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceView;
import com.meepio.middleware.weaver.sdk.cache.ServiceViewCache;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * SDK 本地磁盘快照缓存存储（{@code SdkDiskSnapshot}）：仅用于控制面完全不可达 / 进程重启时的冷启动兜底。
 *
 * <p><b>安全红线（与设计基线 §10.4 对齐）：</b></p>
 * <ul>
 *   <li>磁盘缓存是兜底，不是正常视图源：加载后视图固定标记 {@code stale=true}、{@code source=DISK}；</li>
 *   <li>stale 视图禁止参与服务端版本比较、禁止作为 DELTA 基线；</li>
 *   <li>文件只保存客户端可见的 {@link ServiceView} 与元数据
 *       （serviceKey、protocolVersion、apRev、cpRev、viewDigest、wroteAtMs、checksum），
 *       禁止存放 anchor、墓碑、健康 overlay 源信息、ACL、Token/凭据或任何 CP 内部状态；</li>
 *   <li>文件权限尽力设置为 {@code 0600}，写入采用 “临时文件 + fsync + 原子 rename”，
 *       加载时校验魔数/格式版本/协议版本/校验和/文件名，校验失败自动删除并忽略，不影响启动。</li>
 * </ul>
 *
 * <p>文件格式（大端）：</p>
 * <pre>
 * MAGIC(8 bytes: "WEAVSDK1") | formatVersion(4) | checksum(64 ASCII hex) | bodyLength(4) | body
 * body = serviceKeyLength(4) + serviceKeyBytes + protocolVersion(4) + apRev(8) + cpRev(8)
 *        + wroteAtMs(8) + viewDigestLength(4) + viewDigestBytes + payloadLength(4) + payloadBytes
 * </pre>
 *
 * <p>校验和覆盖整个 body 的 SHA-256 十六进制摘要；payload 为 {@link ServiceView} 的确定性序列化字节。</p>
 *
 * <p>容量控制：按 {@code wroteAtMs} 做字节 LRU 与 TTL 淘汰；写操作串行化（由
 * {@link DiskSnapshotWriter} 单线程调用），读操作仅在启动阶段执行一次。</p>
 */
public final class DiskSnapshotStore {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DiskSnapshotStore.class);
    /** 文件魔数：8 字节 ASCII，标识 Weaver SDK 磁盘快照。 */
    private static final byte[] MAGIC = new byte[]{'W', 'E', 'A', 'V', 'S', 'D', 'K', '1'};
    /** 文件格式版本；格式不兼容时按损坏处理并删除。 */
    private static final int FORMAT_VERSION = 1;
    /** SHA-256 十六进制校验和固定长度（64 个 ASCII 字符）。 */
    private static final int CHECKSUM_LENGTH = 64;
    /** 文件头长度：魔数 + 格式版本 + 校验和 + body 长度。 */
    private static final int HEADER_LENGTH = MAGIC.length + 4 + CHECKSUM_LENGTH + 4;
    /** 缓存文件后缀；加载时仅扫描该后缀文件。 */
    private static final String FILE_SUFFIX = ".wsnap";
    /** 临时文件前缀；与正式文件后缀一致但不以十六进制 hash 命名，加载时会被文件名校验判为损坏并清理。 */
    private static final String TEMP_PREFIX = ".tmp-";

    /** 缓存目录。 */
    private final Path directory;
    /** 所有缓存文件总字节上限。 */
    private final long maxCacheBytes;
    /** 最多缓存服务数。 */
    private final int maxServices;
    /** 缓存 TTL（毫秒），超过视为不可用并删除。 */
    private final long cacheTtlMs;
    /** 可注入时钟：用于 TTL 判断、wroteAtMs 与 stale 年龄计算。 */
    private final Clock clock;
    /** 指标计数器。 */
    private final DiskSnapshotMetrics metrics = new DiskSnapshotMetrics();
    /** 目录内由本存储管理/启动加载到的文件索引：服务内部键 -> 文件元数据。 */
    private final ConcurrentMap<String, IndexedFile> index = new ConcurrentHashMap<String, IndexedFile>();
    /** 索引与淘汰操作的串行锁：写与淘汰在单线程执行，锁用于防外部并发调用破坏预算。 */
    private final Object budgetLock = new Object();

    /**
     * 构造磁盘快照存储（不执行磁盘 IO，目录在首次写入时创建）。
     *
     * @param directory     缓存目录，不能为空
     * @param maxCacheBytes 总字节上限，必须为正数
     * @param maxServices   服务数上限，必须为正数
     * @param cacheTtlMs    缓存 TTL（毫秒），必须为正数
     * @param clock         可注入时钟，不能为空
     */
    public DiskSnapshotStore(Path directory, long maxCacheBytes, int maxServices, long cacheTtlMs, Clock clock) {
        this.directory = Objects.requireNonNull(directory, "directory");
        if (maxCacheBytes <= 0L) {
            throw new IllegalArgumentException("maxCacheBytes must be positive");
        }
        if (maxServices <= 0) {
            throw new IllegalArgumentException("maxServices must be positive");
        }
        if (cacheTtlMs <= 0L) {
            throw new IllegalArgumentException("cacheTtlMs must be positive");
        }
        this.maxCacheBytes = maxCacheBytes;
        this.maxServices = maxServices;
        this.cacheTtlMs = cacheTtlMs;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** @return 缓存目录 */
    public Path directory() {
        return directory;
    }

    /** @return 当前指标计数快照 */
    public DiskSnapshotStats stats() {
        return metrics.snapshot();
    }

    /**
     * 记录一次 stale 视图对外返回，并累加其年龄指标。
     *
     * @param snapshotWroteAtMs 该 stale 视图的磁盘写入时间（毫秒）
     */
    public void recordStaleViewServed(long snapshotWroteAtMs) {
        long ageMs = Math.max(0L, clock.currentTimeMillis() - snapshotWroteAtMs);
        metrics.recordStaleViewServed(ageMs);
    }

    /**
     * 启动加载：扫描目录内全部缓存文件，校验后按预算淘汰，并把存活的 stale 视图写入内存缓存。
     *
     * <p>局部流程：读取目录（不存在直接返回，不创建目录）-> 逐文件解析校验（损坏或文件名不匹配直接删除并计数）->
     * TTL 过期删除 -> 按 {@code wroteAtMs} 升序淘汰超出服务数与字节上限的最旧文件 ->
     * 存活文件登记索引并通过 {@link ServiceViewCache#putStaleIfAbsent} 注入 stale 视图。</p>
     *
     * <p>任何磁盘/解析异常都不会向外抛出，保证目录损坏或文件缺失不影响客户端启动。</p>
     *
     * @param cache           目标内存缓存，不能为空
     * @param protocolVersion 当前客户端协议版本，与缓存文件不一致时按损坏删除
     */
    public void loadInto(ServiceViewCache cache, int protocolVersion) {
        Objects.requireNonNull(cache, "cache");
        if (!Files.exists(directory)) {
            return;
        }
        if (!Files.isDirectory(directory)) {
            LOGGER.warn("disk snapshot path is not a directory, skip loading: {}", directory);
            return;
        }
        final long now = clock.currentTimeMillis();
        final List<LoadedFile> loaded = new ArrayList<LoadedFile>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "*" + FILE_SUFFIX)) {
            for (Path file : stream) {
                LoadedFile loadedFile = loadFile(file, protocolVersion);
                if (loadedFile == null) {
                    continue;
                }
                // 读取成功计数；TTL 判断在读取成功之后，过期文件计入淘汰而不是损坏。
                metrics.recordRead();
                if (now - loadedFile.wroteAtMs > cacheTtlMs) {
                    deleteQuietly(file);
                    metrics.recordEvict();
                    continue;
                }
                loaded.add(loadedFile);
            }
        } catch (IOException ioFailure) {
            LOGGER.warn("scan disk snapshot directory failed, skip loading: {}", ioFailure.getMessage());
            return;
        }
        synchronized (budgetLock) {
            // 按写入时间升序排列：最旧在前，依次淘汰；相同时间按服务键字典序保证确定性。
            Collections.sort(loaded, new Comparator<LoadedFile>() {
                @Override
                public int compare(LoadedFile left, LoadedFile right) {
                    int byTime = Long.compare(left.wroteAtMs, right.wroteAtMs);
                    return byTime != 0 ? byTime : left.serviceKeyId.compareTo(right.serviceKeyId);
                }
            });
            long totalBytes = 0L;
            for (LoadedFile file : loaded) {
                totalBytes += file.sizeBytes;
            }
            int start = 0;
            while (start < loaded.size()
                    && ((loaded.size() - start) > maxServices || totalBytes > maxCacheBytes)) {
                LoadedFile evicted = loaded.get(start++);
                deleteQuietly(evicted.path);
                metrics.recordEvict();
                totalBytes -= evicted.sizeBytes;
            }
            for (int i = start; i < loaded.size(); i++) {
                LoadedFile file = loaded.get(i);
                index.put(file.serviceKeyId, new IndexedFile(file.path, file.sizeBytes, file.wroteAtMs));
                // 仅当服务尚无在线条目时写入 stale 兜底视图；正常启动缓存为空，必然写入成功。
                cache.putStaleIfAbsent(file.snapshot);
            }
        }
    }

    /**
     * 异步写入入口调用的原子持久化方法：把在线快照以 “临时文件 + fsync + 原子 rename” 写入磁盘。
     *
     * <p>只接受在线（非 stale）快照，写入超过总字节上限的单文件将直接拒绝；
     * 写入成功后更新索引并执行容量淘汰（TTL 外的服务数与字节预算）。</p>
     *
     * @param snapshot        待持久化的在线快照，不能为空且不能是 stale
     * @param protocolVersion 客户端协议版本，写入文件头用于后续兼容校验
     * @return true 表示已成功原子落盘；false 表示目录不可写/IO 失败/单文件超限
     * @throws IllegalArgumentException 入参非法或传入 stale 快照时
     */
    public boolean write(ServiceViewSnapshot snapshot, int protocolVersion) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        if (snapshot.isStale()) {
            // 安全红线：stale 视图禁止再写回磁盘，避免陈旧数据刷新 TTL 长期驻留。
            throw new IllegalArgumentException("stale snapshot must not be persisted");
        }
        if (protocolVersion <= 0) {
            throw new IllegalArgumentException("protocolVersion must be positive");
        }
        final String serviceKeyId = SdkKeys.serviceKeyId(snapshot.serviceKey());
        final long wroteAtMs = clock.currentTimeMillis();
        final byte[] fileBytes;
        try {
            fileBytes = encode(snapshot, protocolVersion, wroteAtMs);
        } catch (IOException | RuntimeException failure) {
            // 序列化失败（含非法 ServiceKey/视图不匹配）属于调用数据问题，记录后跳过本文件，不影响在线链路。
            LOGGER.warn("encode disk snapshot failed for {}: {}", serviceKeyId, failure.getMessage());
            return false;
        }
        if (fileBytes.length > maxCacheBytes) {
            LOGGER.warn("disk snapshot exceeds maxCacheBytes ({} > {}), skip writing service {}",
                    fileBytes.length, maxCacheBytes, serviceKeyId);
            return false;
        }
        try {
            ensureDirectory();
        } catch (IOException directoryFailure) {
            LOGGER.warn("prepare disk snapshot directory failed: {}", directoryFailure.getMessage());
            return false;
        }
        final Path target = directory.resolve(fileName(serviceKeyId));
        final Path temp;
        try {
            temp = Files.createTempFile(directory, TEMP_PREFIX, FILE_SUFFIX);
        } catch (IOException createFailure) {
            LOGGER.warn("create temp disk snapshot file failed: {}", createFailure.getMessage());
            return false;
        }
        try {
            writeAndSync(temp, fileBytes);
            restrictPermissions(temp);
            moveAtomically(temp, target);
            syncDirectoryBestEffort();
        } catch (IOException | RuntimeException failure) {
            deleteQuietly(temp);
            LOGGER.warn("write disk snapshot failed for {}: {}", serviceKeyId, failure.getMessage());
            return false;
        }
        metrics.recordWrite();
        synchronized (budgetLock) {
            index.put(serviceKeyId, new IndexedFile(target, fileBytes.length, wroteAtMs));
            enforceBudgetsLocked();
        }
        return true;
    }

    /**
     * 加载并校验单个缓存文件。
     *
     * <p>局部流程：检查普通文件与大小上限 -> 读全部字节 -> 解析文件头魔数/格式版本/校验和/body 长度 ->
     * 解析 body 并校验协议版本、字段非负、ServiceKey 一致、文件名与 ServiceKey hash 匹配 ->
     * 构造 stale 快照。任何校验失败都会删除文件、记录损坏计数并返回 null。</p>
     *
     * @param file            缓存文件路径
     * @param protocolVersion 期望协议版本
     * @return 校验通过的文件内容；失败返回 null
     */
    private LoadedFile loadFile(Path file, int protocolVersion) {
        try {
            if (!Files.isRegularFile(file)) {
                return null;
            }
            long size = Files.size(file);
            if (size <= 0L || size > maxCacheBytes || size > Integer.MAX_VALUE) {
                throw new IOException("invalid cache file size: " + size);
            }
            byte[] bytes = Files.readAllBytes(file);
            Decoded decoded = decode(bytes, protocolVersion);
            String expectedName = fileName(decoded.serviceKeyId);
            if (!expectedName.equals(file.getFileName().toString())) {
                throw new IOException("cache file name does not match service key hash");
            }
            ServiceViewSnapshot snapshot = ServiceViewSnapshot.staleFromDisk(decoded.view,
                    new ViewVersion(decoded.apRev, decoded.cpRev), decoded.viewDigest, decoded.wroteAtMs);
            return new LoadedFile(decoded.serviceKeyId, file, size, decoded.wroteAtMs, snapshot);
        } catch (IOException | RuntimeException failure) {
            metrics.recordCorrupt();
            LOGGER.warn("invalid disk snapshot file {}, delete it: {}", file.getFileName(), failure.getMessage());
            deleteQuietly(file);
            return null;
        }
    }

    /**
     * 编码快照为完整文件字节。
     *
     * @param snapshot        在线快照
     * @param protocolVersion 协议版本
     * @param wroteAtMs       写入时间（毫秒）
     * @return 文件完整字节
     * @throws IOException 序列化或校验失败
     */
    private static byte[] encode(ServiceViewSnapshot snapshot, int protocolVersion, long wroteAtMs)
            throws IOException {
        byte[] serviceKeyBytes = StableSerializer.serialize(snapshot.serviceKey());
        byte[] viewDigestBytes = snapshot.viewDigest().getBytes(StandardCharsets.UTF_8);
        byte[] payload = StableSerializer.serialize(snapshot.view());
        ByteArrayOutputStream bodyBuffer = new ByteArrayOutputStream(serviceKeyBytes.length + payload.length + 64);
        DataOutputStream body = new DataOutputStream(bodyBuffer);
        writeBytes(body, serviceKeyBytes);
        body.writeInt(protocolVersion);
        body.writeLong(snapshot.apRev());
        body.writeLong(snapshot.cpRev());
        body.writeLong(wroteAtMs);
        writeBytes(body, viewDigestBytes);
        writeBytes(body, payload);
        body.flush();
        byte[] bodyBytes = bodyBuffer.toByteArray();
        String checksum = StableSerializer.sha256Hex(bodyBytes);
        byte[] checksumBytes = checksum.getBytes(StandardCharsets.US_ASCII);
        if (checksumBytes.length != CHECKSUM_LENGTH) {
            throw new IOException("unexpected checksum length: " + checksumBytes.length);
        }
        ByteArrayOutputStream fileBuffer = new ByteArrayOutputStream(HEADER_LENGTH + bodyBytes.length);
        DataOutputStream out = new DataOutputStream(fileBuffer);
        out.write(MAGIC);
        out.writeInt(FORMAT_VERSION);
        out.write(checksumBytes);
        out.writeInt(bodyBytes.length);
        out.write(bodyBytes);
        out.flush();
        return fileBuffer.toByteArray();
    }

    /**
     * 解码并校验完整文件字节。
     *
     * @param bytes           文件字节
     * @param protocolVersion 期望协议版本
     * @return 解码结果
     * @throws IOException 格式/校验/协议版本/内容一致性任意失败
     */
    private static Decoded decode(byte[] bytes, int protocolVersion) throws IOException {
        if (bytes.length < HEADER_LENGTH) {
            throw new IOException("cache file too short");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        byte[] magic = new byte[MAGIC.length];
        buffer.get(magic);
        for (int i = 0; i < MAGIC.length; i++) {
            if (magic[i] != MAGIC[i]) {
                throw new IOException("bad magic");
            }
        }
        int formatVersion = buffer.getInt();
        if (formatVersion != FORMAT_VERSION) {
            throw new IOException("unsupported format version: " + formatVersion);
        }
        byte[] checksumBytes = new byte[CHECKSUM_LENGTH];
        buffer.get(checksumBytes);
        String expectedChecksum = new String(checksumBytes, StandardCharsets.US_ASCII);
        int bodyLength = buffer.getInt();
        if (bodyLength < 0 || bodyLength != buffer.remaining()) {
            throw new IOException("body length mismatch: declared " + bodyLength + ", actual " + buffer.remaining());
        }
        byte[] bodyBytes = new byte[bodyLength];
        buffer.get(bodyBytes);
        String actualChecksum = StableSerializer.sha256Hex(bodyBytes);
        if (!expectedChecksum.equals(actualChecksum)) {
            throw new IOException("checksum mismatch");
        }
        DataInputStream body = new DataInputStream(new ByteArrayInputStream(bodyBytes));
        byte[] serviceKeyBytes = readBytes(body);
        ServiceKey serviceKey = ServiceKey.parseFrom(serviceKeyBytes);
        SdkKeys.validateServiceKey(serviceKey);
        int fileProtocolVersion = body.readInt();
        if (fileProtocolVersion != protocolVersion) {
            throw new IOException("protocol version mismatch: file " + fileProtocolVersion
                    + ", client " + protocolVersion);
        }
        long apRev = body.readLong();
        long cpRev = body.readLong();
        long wroteAtMs = body.readLong();
        if (apRev < 0L || cpRev < 0L || wroteAtMs <= 0L) {
            throw new IOException("invalid negative or zero metadata");
        }
        String viewDigest = new String(readBytes(body), StandardCharsets.UTF_8);
        byte[] payload = readBytes(body);
        if (body.read() != -1) {
            throw new IOException("trailing bytes after payload");
        }
        ServiceView view = ServiceView.parseFrom(payload);
        if (!SdkKeys.sameServiceKey(serviceKey, view.getServiceKey())) {
            throw new IOException("service key mismatch between metadata and view");
        }
        return new Decoded(serviceKey, apRev, cpRev, viewDigest, wroteAtMs, view, SdkKeys.serviceKeyId(serviceKey));
    }

    /** 写入 body：先写 4 字节长度，再写内容；长度非法时由 readBytes 兜底校验。 */
    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    /** 读取长度前缀字节块；长度必须为非负且不超过剩余可读字节数，防止异常分配内存。 */
    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IOException("invalid field length: " + length);
        }
        byte[] value = new byte[length];
        in.readFully(value);
        return value;
    }

    /** 写临时文件并强制刷盘，保证 rename 前内容已落盘。 */
    private static void writeAndSync(Path temp, byte[] bytes) throws IOException {
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
    }

    /** 尽力把文件权限限制为 0600；非 POSIX 文件系统忽略失败。 */
    private static void restrictPermissions(Path file) {
        try {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        } catch (IOException | UnsupportedOperationException | SecurityException ignored) {
            // 权限收紧是防御性加固，失败不影响功能。
        }
    }

    /** 原子替换目标文件；文件系统不支持 ATOMIC_MOVE 时退化到普通替换。 */
    private static void moveAtomically(Path temp, Path target) throws IOException {
        try {
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /** 尽力 fsync 目录项，保证 rename 元数据落盘；失败仅忽略（部分平台不支持对目录 force）。 */
    private void syncDirectoryBestEffort() {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | RuntimeException ignored) {
            // 目录 fsync 为可选加固项，失败不影响原子替换语义。
        }
    }

    /** 创建缓存目录（含父目录）；路径存在但不是目录时抛出异常。 */
    private void ensureDirectory() throws IOException {
        if (Files.exists(directory)) {
            if (!Files.isDirectory(directory)) {
                throw new IOException("snapshot path exists but is not a directory: " + directory);
            }
            return;
        }
        Files.createDirectories(directory);
    }

    /**
     * 在预算锁内按最旧优先淘汰索引中的文件，直到满足服务数上限与总字节上限。
     *
     * <p>淘汰按 {@code wroteAtMs} 升序（最旧优先），同时间按文件路径字典序保证确定性。</p>
     */
    private void enforceBudgetsLocked() {
        List<IndexedFileEntry> entries = new ArrayList<IndexedFileEntry>();
        long totalBytes = 0L;
        for (java.util.Map.Entry<String, IndexedFile> entry : index.entrySet()) {
            entries.add(new IndexedFileEntry(entry.getKey(), entry.getValue()));
            totalBytes += entry.getValue().sizeBytes;
        }
        if (entries.size() <= maxServices && totalBytes <= maxCacheBytes) {
            return;
        }
        Collections.sort(entries, new Comparator<IndexedFileEntry>() {
            @Override
            public int compare(IndexedFileEntry left, IndexedFileEntry right) {
                int byTime = Long.compare(left.file.wroteAtMs, right.file.wroteAtMs);
                return byTime != 0 ? byTime : left.serviceKeyId.compareTo(right.serviceKeyId);
            }
        });
        // 已排序副本按索引遍历，避免在遍历过程中修改 entries 触发 ConcurrentModificationException。
        int remaining = entries.size();
        for (int i = 0; i < entries.size(); i++) {
            if (remaining <= maxServices && totalBytes <= maxCacheBytes) {
                break;
            }
            IndexedFileEntry entry = entries.get(i);
            if (index.remove(entry.serviceKeyId, entry.file)) {
                deleteQuietly(entry.file.path);
                metrics.recordEvict();
                totalBytes -= entry.file.sizeBytes;
                remaining--;
            }
        }
    }

    /** 删除文件（忽略不存在与删除失败）。 */
    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // 删除失败不影响在线链路；损坏文件下次加载会再次校验并尝试清理。
        }
    }

    /** 计算缓存文件名：服务内部键 SHA-256 十六进制 + 后缀，避免 NUL / 路径分隔符等非法文件名字符。 */
    private static String fileName(String serviceKeyId) {
        return StableSerializer.sha256Hex(serviceKeyId.getBytes(StandardCharsets.UTF_8)) + FILE_SUFFIX;
    }

    /** 索引条目：文件路径、大小与写入时间。 */
    private static final class IndexedFile {
        /** 文件路径。 */
        private final Path path;
        /** 文件字节大小。 */
        private final long sizeBytes;
        /** 写入时间（毫秒）。 */
        private final long wroteAtMs;

        private IndexedFile(Path path, long sizeBytes, long wroteAtMs) {
            this.path = path;
            this.sizeBytes = sizeBytes;
            this.wroteAtMs = wroteAtMs;
        }
    }

    /** 淘汰排序用的临时条目（服务键 + 文件元数据）。 */
    private static final class IndexedFileEntry {
        private final String serviceKeyId;
        private final IndexedFile file;

        private IndexedFileEntry(String serviceKeyId, IndexedFile file) {
            this.serviceKeyId = serviceKeyId;
            this.file = file;
        }
    }

    /** 启动加载得到的有效文件。 */
    private static final class LoadedFile {
        /** 服务内部键。 */
        private final String serviceKeyId;
        /** 文件路径。 */
        private final Path path;
        /** 文件大小。 */
        private final long sizeBytes;
        /** 写入时间。 */
        private final long wroteAtMs;
        /** 标记为 stale 的快照对象。 */
        private final ServiceViewSnapshot snapshot;

        private LoadedFile(String serviceKeyId, Path path, long sizeBytes, long wroteAtMs,
                           ServiceViewSnapshot snapshot) {
            this.serviceKeyId = serviceKeyId;
            this.path = path;
            this.sizeBytes = sizeBytes;
            this.wroteAtMs = wroteAtMs;
            this.snapshot = snapshot;
        }
    }

    /** 文件解码结果。 */
    private static final class Decoded {
        private final ServiceKey serviceKey;
        private final long apRev;
        private final long cpRev;
        private final String viewDigest;
        private final long wroteAtMs;
        private final ServiceView view;
        private final String serviceKeyId;

        private Decoded(ServiceKey serviceKey, long apRev, long cpRev, String viewDigest, long wroteAtMs,
                        ServiceView view, String serviceKeyId) {
            this.serviceKey = serviceKey;
            this.apRev = apRev;
            this.cpRev = cpRev;
            this.viewDigest = viewDigest;
            this.wroteAtMs = wroteAtMs;
            this.view = view;
            this.serviceKeyId = serviceKeyId;
        }
    }
}
