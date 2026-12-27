package com.meepio.middleware.weaver.cp.raft.storage;

import com.alipay.sofa.jraft.entity.EnumOutter;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.LogId;
import com.alipay.sofa.jraft.entity.codec.DefaultLogEntryCodecFactory;
import com.alipay.sofa.jraft.option.LogStorageOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 纯 Java 文件日志存储单测：覆盖批量追加与读取、重启后日志恢复、前后缀截断、
 * reset 语义（保留既有条目 / 生成 NO_OP 占位）以及文件尾部损坏时只保留合法前缀。
 */
class FileLogStorageTest {

    /** 构造数据日志条目。 */
    private static LogEntry entry(long index, long term) {
        LogEntry entry = new LogEntry(EnumOutter.EntryType.ENTRY_TYPE_DATA);
        entry.setId(new LogId(index, term));
        entry.setData(ByteBuffer.wrap(("value-" + index).getBytes(StandardCharsets.UTF_8)));
        return entry;
    }

    /** 初始化指定目录的日志存储。 */
    private static FileLogStorage open(Path dir) {
        FileLogStorage storage = new FileLogStorage(dir.toString(), new RaftOptions());
        LogStorageOptions options = new LogStorageOptions();
        options.setLogEntryCodecFactory(DefaultLogEntryCodecFactory.getInstance());
        assertThat(storage.init(options)).isTrue();
        return storage;
    }

    /** 批量追加与单条追加都能按索引读取，重启后日志完整恢复。 */
    @Test
    void appendReadAndReload(@TempDir Path tempDir) {
        FileLogStorage storage = open(tempDir);
        assertThat(storage.getFirstLogIndex()).isEqualTo(1L);
        assertThat(storage.getLastLogIndex()).isZero();

        assertThat(storage.appendEntries(Arrays.asList(entry(1L, 1L), entry(2L, 1L)))).isEqualTo(2);
        assertThat(storage.appendEntry(entry(3L, 2L))).isTrue();
        assertThat(storage.entryCount()).isEqualTo(3);
        assertThat(storage.getFirstLogIndex()).isEqualTo(1L);
        assertThat(storage.getLastLogIndex()).isEqualTo(3L);
        assertThat(storage.getTerm(2L)).isEqualTo(1L);
        assertThat(storage.getTerm(3L)).isEqualTo(2L);
        assertThat(storage.getTerm(99L)).isZero();
        assertThat(storage.getEntry(2L).getData().array()).isEqualTo("value-2".getBytes(StandardCharsets.UTF_8));
        assertThat(storage.getEntry(0L)).isNull();
        storage.shutdown();

        // 重启（重新 init）后从文件恢复全部条目，索引与任期一致。
        FileLogStorage reopened = open(tempDir);
        assertThat(reopened.entryCount()).isEqualTo(3);
        assertThat(reopened.getFirstLogIndex()).isEqualTo(1L);
        assertThat(reopened.getLastLogIndex()).isEqualTo(3L);
        assertThat(reopened.getTerm(3L)).isEqualTo(2L);
        assertThat(reopened.getEntry(1L)).isNotNull();
        reopened.shutdown();
    }

    /** 截断后缀、截断前缀后内存索引与重载结果都保持一致。 */
    @Test
    void truncatePrefixAndSuffixPersist(@TempDir Path tempDir) {
        FileLogStorage storage = open(tempDir);
        assertThat(storage.appendEntries(Arrays.asList(entry(1L, 1L), entry(2L, 1L),
                entry(3L, 1L), entry(4L, 1L)))).isEqualTo(4);

        // 截断后缀：只保留到索引 3。
        assertThat(storage.truncateSuffix(3L)).isTrue();
        assertThat(storage.getLastLogIndex()).isEqualTo(3L);
        assertThat(storage.getEntry(4L)).isNull();

        // 截断前缀：保留从索引 2 开始。
        assertThat(storage.truncatePrefix(2L)).isTrue();
        assertThat(storage.getFirstLogIndex()).isEqualTo(2L);
        assertThat(storage.getEntry(1L)).isNull();
        assertThat(storage.getEntry(2L)).isNotNull();
        // 再次请求不高于当前起点的前缀截断应为无操作并返回 true。
        assertThat(storage.truncatePrefix(2L)).isTrue();
        storage.shutdown();

        FileLogStorage reopened = open(tempDir);
        assertThat(reopened.getFirstLogIndex()).isEqualTo(2L);
        assertThat(reopened.getLastLogIndex()).isEqualTo(3L);
        assertThat(reopened.entryCount()).isEqualTo(2);
        assertThat(reopened.getEntry(1L)).isNull();
        assertThat(reopened.getEntry(3L)).isNotNull();
        reopened.shutdown();
    }

    /** reset：存在目标索引条目时保留它；不存在时生成 term=0 的 NO_OP 占位条目并从目标索引起步。 */
    @Test
    void resetKeepsExistingEntryOrCreatesNoOp(@TempDir Path tempDir) {
        FileLogStorage storage = open(tempDir);
        assertThat(storage.appendEntries(Arrays.asList(entry(1L, 1L), entry(2L, 1L),
                entry(3L, 1L)))).isEqualTo(3);

        // 目标索引 2 存在：保留该条目，清空其余日志。
        assertThat(storage.reset(2L)).isTrue();
        assertThat(storage.getFirstLogIndex()).isEqualTo(2L);
        assertThat(storage.getLastLogIndex()).isEqualTo(2L);
        assertThat(storage.getTerm(2L)).isEqualTo(1L);

        // 目标索引 10 不存在：生成 NO_OP 占位条目（term=0）。
        assertThat(storage.reset(10L)).isTrue();
        assertThat(storage.getFirstLogIndex()).isEqualTo(10L);
        assertThat(storage.getLastLogIndex()).isEqualTo(10L);
        LogEntry noOp = storage.getEntry(10L);
        assertThat(noOp.getType()).isEqualTo(EnumOutter.EntryType.ENTRY_TYPE_NO_OP);
        assertThat(noOp.getId().getTerm()).isZero();
        assertThatThrownBy(() -> storage.reset(0L)).isInstanceOf(IllegalArgumentException.class);
        storage.shutdown();

        FileLogStorage reopened = open(tempDir);
        assertThat(reopened.getFirstLogIndex()).isEqualTo(10L);
        assertThat(reopened.getLastLogIndex()).isEqualTo(10L);
        assertThat(reopened.getEntry(10L).getType()).isEqualTo(EnumOutter.EntryType.ENTRY_TYPE_NO_OP);
        reopened.shutdown();
    }

    /** 文件尾部截断/垃圾字节在启动时被丢弃，只保留从头开始的合法前缀。 */
    @Test
    void corruptedTailIsTruncatedOnInit(@TempDir Path tempDir) throws Exception {
        FileLogStorage storage = open(tempDir);
        assertThat(storage.appendEntries(Arrays.asList(entry(1L, 1L), entry(2L, 1L)))).isEqualTo(2);
        Path file = storage.logFile();
        storage.shutdown();

        // 模拟写入途中宕机：在合法记录后追加半条记录头与垃圾字节。
        Files.write(file, new byte[] {0x57, 0x4C, 0x4F, 0x47, 1, 2, 3},
                StandardOpenOption.APPEND);

        FileLogStorage reopened = open(tempDir);
        assertThat(reopened.entryCount()).isEqualTo(2);
        assertThat(reopened.getLastLogIndex()).isEqualTo(2L);
        assertThat(reopened.getEntry(2L)).isNotNull();
        // 损坏尾部已被物理截断，后续追加可以正常读取。
        assertThat(reopened.appendEntry(entry(3L, 1L))).isTrue();
        assertThat(reopened.getLastLogIndex()).isEqualTo(3L);
        reopened.shutdown();
    }
}
