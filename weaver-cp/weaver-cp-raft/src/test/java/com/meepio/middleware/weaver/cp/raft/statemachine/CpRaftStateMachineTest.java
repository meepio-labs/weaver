package com.meepio.middleware.weaver.cp.raft.statemachine;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.entity.RaftOutter;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import com.google.protobuf.Message;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.raft.idempotency.IdempotencyPolicy;
import com.meepio.middleware.weaver.cp.raft.internal.codec.CpCommandCodec;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CP Raft 状态机适配层单测：覆盖正常命令 apply 与投影更新、损坏日志确定性空推进、
 * 快照保存/加载往返、损坏快照拒绝加载以及 awaitApplied 追平等待。
 */
class CpRaftStateMachineTest {
    /** 测试命名空间。 */
    private static final String NAMESPACE = "ns";
    /** 测试服务键。 */
    private static final CpServiceKey SERVICE = CpServiceKey.of(NAMESPACE, "default", "service-a");
    /** 测试持久实例键。 */
    private static final CpInstanceKey INSTANCE = CpInstanceKey.of(SERVICE, "10.0.0.1", 8080);

    /** 默认幂等策略（保留 1 天、容量充裕、响应体 64KB）。 */
    private static IdempotencyPolicy defaultPolicy() {
        return IdempotencyPolicy.of(86_400_000L, 1000, 64 * 1024);
    }

    /** 构造一条合法的持久实例写命令并编码为确定性字节。 */
    private static byte[] encodedInstanceCommand(String idempotencyKey, long proposedAtMs) {
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 100,
                Collections.singletonMap("version", "v1"), "http", "az1", "bj", "1.0.0", "default");
        CpCommand command = CpCommandCodec.createCommand("alice", idempotencyKey, proposedAtMs,
                PersistentInstanceWrite.of(INSTANCE, spec));
        return CpCommandCodec.encode(command);
    }

    /** 构造单条目的测试迭代器。 */
    private static Iterator iteratorOf(LogEntry... entries) {
        return new StubIterator(Arrays.asList(entries));
    }

    /** 正常命令 apply：状态机、投影缓存、lastAppliedIndex 同步推进，闭包拿到业务结果与 OK 状态。 */
    @Test
    void applyValidCommandUpdatesStateMachineProjectionAndClosure() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpProjectionCache cache = new CpProjectionCache();
        CpRaftStateMachine adapter = new CpRaftStateMachine(stateMachine, cache, new MetricsRegistry());

        TestClosure closure = new TestClosure();
        adapter.onApply(iteratorOf(new LogEntry(1L, 1L,
                ByteBuffer.wrap(encodedInstanceCommand("idem-1", 1000L)), closure)));

        assertThat(adapter.lastAppliedIndex()).isEqualTo(1L);
        assertThat(stateMachine.appliedIndex()).isEqualTo(1L);
        assertThat(cache.appliedIndex()).isEqualTo(1L);
        assertThat(cache.state().projection(SERVICE).cpRev()).isEqualTo(1L);
        assertThat(cache.state().projection(SERVICE).persistentInstances()).containsOnlyKeys(INSTANCE);
        assertThat(closure.completed).isTrue();
        assertThat(closure.result).isNotNull();
        assertThat(closure.result.result().code()).isEqualTo(ErrorCode.OK);
        assertThat(closure.status).isNotNull();
        assertThat(closure.status.isOk()).isTrue();
    }

    /** 损坏日志字节：执行确定性空推进，不改变业务状态，闭包拿到 INTERNAL 失败结果，JRaft 状态仍为 OK。 */
    @Test
    void corruptedCommandAdvancesDeterministically() {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpProjectionCache cache = new CpProjectionCache();
        CpRaftStateMachine adapter = new CpRaftStateMachine(stateMachine, cache, new MetricsRegistry());

        TestClosure closure = new TestClosure();
        adapter.onApply(iteratorOf(new LogEntry(7L, 2L, ByteBuffer.wrap(new byte[] {1, 2, 3}), closure)));

        assertThat(adapter.lastAppliedIndex()).isEqualTo(7L);
        assertThat(stateMachine.appliedIndex()).isEqualTo(7L);
        assertThat(cache.appliedIndex()).isEqualTo(7L);
        // 无服务受影响：投影不产生任何服务。
        assertThat(cache.state().services()).isEmpty();
        assertThat(closure.completed).isTrue();
        assertThat(closure.result.result().code()).isEqualTo(ErrorCode.INTERNAL);
        assertThat(closure.result.affectedServices()).isEmpty();
        // 业务失败不阻断 apply，JRaft 层始终收到 OK。
        assertThat(closure.status.isOk()).isTrue();
    }

    /** 快照保存后能在全新适配层上完整加载：状态机、投影缓存与 lastAppliedIndex 全部恢复。 */
    @Test
    void snapshotSaveAndLoadRoundTrip(@TempDir Path tempDir) throws Exception {
        CpStateMachine sourceState = new CpStateMachine(defaultPolicy());
        CpRaftStateMachine source = new CpRaftStateMachine(sourceState, new CpProjectionCache(),
                new MetricsRegistry());
        source.onApply(iteratorOf(new LogEntry(1L, 1L,
                ByteBuffer.wrap(encodedInstanceCommand("idem-snap", 1000L)), new TestClosure())));

        StubSnapshotWriter writer = new StubSnapshotWriter(tempDir);
        AtomicReference<Status> saveStatus = new AtomicReference<Status>();
        CountDownLatch saveLatch = new CountDownLatch(1);
        source.onSnapshotSave(writer, status -> {
            saveStatus.set(status);
            saveLatch.countDown();
        });
        assertThat(saveLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(saveStatus.get()).isNotNull();
        assertThat(saveStatus.get().isOk()).isTrue();
        assertThat(writer.addedFiles).containsExactly(CpRaftStateMachine.SNAPSHOT_FILE);
        assertThat(Files.isRegularFile(tempDir.resolve(CpRaftStateMachine.SNAPSHOT_FILE))).isTrue();

        CpStateMachine restoredState = new CpStateMachine(defaultPolicy());
        CpProjectionCache restoredCache = new CpProjectionCache();
        CpRaftStateMachine restored = new CpRaftStateMachine(restoredState, restoredCache,
                new MetricsRegistry());
        assertThat(restored.onSnapshotLoad(new StubSnapshotReader(tempDir))).isTrue();

        assertThat(restored.lastAppliedIndex()).isEqualTo(1L);
        assertThat(restoredState.appliedIndex()).isEqualTo(1L);
        assertThat(restoredCache.appliedIndex()).isEqualTo(1L);
        assertThat(restoredCache.state().projection(SERVICE).persistentInstances()).containsOnlyKeys(INSTANCE);
        assertThat(restoredState.persistentInstance(INSTANCE)).isNotNull();
    }

    /** 快照文件缺失或损坏时加载返回 false，且不改变现有状态（不部分加载）。 */
    @Test
    void snapshotLoadRejectsMissingOrCorruptedFile(@TempDir Path tempDir) throws Exception {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpProjectionCache cache = new CpProjectionCache();
        CpRaftStateMachine adapter = new CpRaftStateMachine(stateMachine, cache, new MetricsRegistry());

        // 文件缺失：返回 false，现有状态保持不变。
        assertThat(adapter.onSnapshotLoad(new StubSnapshotReader(tempDir))).isFalse();
        assertThat(adapter.lastAppliedIndex()).isZero();
        assertThat(cache.appliedIndex()).isZero();

        // 文件损坏：解码失败返回 false，同样不部分加载。
        Files.write(tempDir.resolve(CpRaftStateMachine.SNAPSHOT_FILE), new byte[] {9, 9, 9});
        assertThat(adapter.onSnapshotLoad(new StubSnapshotReader(tempDir))).isFalse();
        assertThat(adapter.lastAppliedIndex()).isZero();
        assertThat(stateMachine.appliedIndex()).isZero();
        assertThat(cache.appliedIndex()).isZero();
    }

    /** awaitApplied：目标已追平立即返回 true；未追平且超时返回 false；apply 推进后能唤醒等待线程。 */
    @Test
    void awaitAppliedTimesOutAndWakesOnApply() throws Exception {
        CpStateMachine stateMachine = new CpStateMachine(defaultPolicy());
        CpRaftStateMachine adapter = new CpRaftStateMachine(stateMachine, new CpProjectionCache(),
                new MetricsRegistry());

        assertThat(adapter.awaitApplied(0L, 50L)).isTrue();
        assertThat(adapter.awaitApplied(1L, 30L)).isFalse();

        CountDownLatch waiterStarted = new CountDownLatch(1);
        AtomicReference<Boolean> waitResult = new AtomicReference<Boolean>();
        Thread waiter = new Thread(() -> {
            waiterStarted.countDown();
            waitResult.set(adapter.awaitApplied(1L, 3000L));
        });
        waiter.start();
        assertThat(waiterStarted.await(2, TimeUnit.SECONDS)).isTrue();
        // 等待线程进入条件等待后再 apply，验证 signalAll 能及时唤醒。
        Thread.sleep(50L);
        adapter.onApply(iteratorOf(new LogEntry(1L, 1L,
                ByteBuffer.wrap(encodedInstanceCommand("idem-wait", 1000L)), new TestClosure())));
        waiter.join(3000L);
        assertThat(waiter.isAlive()).isFalse();
        assertThat(waitResult.get()).isTrue();
    }

    /** 单条测试日志条目。 */
    private static final class LogEntry {
        /** 日志索引。 */
        final long index;
        /** 日志任期。 */
        final long term;
        /** 日志数据。 */
        final ByteBuffer data;
        /** 提案完成闭包，可为 null。 */
        final Closure done;

        LogEntry(long index, long term, ByteBuffer data, Closure done) {
            this.index = index;
            this.term = term;
            this.data = data;
            this.done = done;
        }
    }

    /** 测试用 JRaft Iterator 桩：按顺序暴露条目，next() 推进游标。 */
    private static final class StubIterator implements Iterator {
        /** 待处理条目列表。 */
        private final List<LogEntry> entries;
        /** 当前游标。 */
        private int cursor;

        StubIterator(List<LogEntry> entries) {
            this.entries = entries;
        }

        @Override
        public boolean hasNext() {
            return cursor < entries.size();
        }

        @Override
        public ByteBuffer next() {
            ByteBuffer data = entries.get(cursor).data;
            cursor++;
            return data;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException("remove");
        }

        @Override
        public void setAutoCommitPerLog(boolean autoCommitPerLog) {
            // 测试桩无需自动提交控制。
        }

        @Override
        public ByteBuffer getData() {
            return entries.get(cursor).data;
        }

        @Override
        public long getIndex() {
            return entries.get(cursor).index;
        }

        @Override
        public long getTerm() {
            return entries.get(cursor).term;
        }

        @Override
        public Closure done() {
            return entries.get(cursor).done;
        }

        @Override
        public boolean commit() {
            return true;
        }

        @Override
        public void commitAndSnapshotSync(Closure done) {
            if (done != null) {
                done.run(Status.OK());
            }
        }

        @Override
        public void setErrorAndRollback(long n, Status st) {
            throw new UnsupportedOperationException("setErrorAndRollback");
        }
    }

    /** 测试用提案闭包：同时验证业务结果回填与 JRaft 状态回调都只触发一次。 */
    private static final class TestClosure implements Closure, CpApplyCompletion {
        /** 业务结果回填值。 */
        CpApplyResult result;
        /** JRaft 完成状态。 */
        Status status;
        /** 是否已回填过业务结果。 */
        boolean completed;

        @Override
        public void complete(CpApplyResult result) {
            this.result = result;
            this.completed = true;
        }

        @Override
        public void run(Status status) {
            this.status = status;
        }
    }

    /** 测试用快照写入器：把 addFile 调用记录到内存列表，文件内容由适配层直接写入目录。 */
    private static final class StubSnapshotWriter extends SnapshotWriter {
        /** 快照目录。 */
        private final Path dir;
        /** 已登记的文件名列表。 */
        final List<String> addedFiles = new ArrayList<String>();

        StubSnapshotWriter(Path dir) {
            this.dir = dir;
        }

        @Override
        public String getPath() {
            return dir.toString();
        }

        @Override
        public Set<String> listFiles() {
            return new HashSet<String>(addedFiles);
        }

        @Override
        public Message getFileMeta(String fileName) {
            return null;
        }

        @Override
        public boolean saveMeta(RaftOutter.SnapshotMeta meta) {
            return true;
        }

        @Override
        public boolean addFile(String fileName, Message meta) {
            return addedFiles.add(fileName);
        }

        @Override
        public boolean removeFile(String fileName) {
            return addedFiles.remove(fileName);
        }

        @Override
        public void close(boolean keepData) throws IOException {
            // 测试桩无需释放资源。
        }

        @Override
        public void close() throws IOException {
            // 测试桩无需释放资源。
        }

        @Override
        public boolean init(Void opts) {
            return true;
        }

        @Override
        public void shutdown() {
            // 测试桩无需释放资源。
        }
    }

    /** 测试用快照读取器：仅提供目录路径，适配层按固定文件名加载。 */
    private static final class StubSnapshotReader extends SnapshotReader {
        /** 快照目录。 */
        private final Path dir;

        StubSnapshotReader(Path dir) {
            this.dir = dir;
        }

        @Override
        public String getPath() {
            return dir.toString();
        }

        @Override
        public Set<String> listFiles() {
            return Collections.emptySet();
        }

        @Override
        public Message getFileMeta(String fileName) {
            return null;
        }

        @Override
        public RaftOutter.SnapshotMeta load() {
            return null;
        }

        @Override
        public String generateURIForCopy() {
            return "";
        }

        @Override
        public void close() throws IOException {
            // 测试桩无需释放资源。
        }

        @Override
        public boolean init(Void opts) {
            return true;
        }

        @Override
        public void shutdown() {
            // 测试桩无需释放资源。
        }
    }
}
