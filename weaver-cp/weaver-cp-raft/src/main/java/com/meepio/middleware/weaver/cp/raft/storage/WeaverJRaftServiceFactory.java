package com.meepio.middleware.weaver.cp.raft.storage;

import com.alipay.sofa.jraft.JRaftServiceFactory;
import com.alipay.sofa.jraft.core.DefaultJRaftServiceFactory;
import com.alipay.sofa.jraft.entity.codec.LogEntryCodecFactory;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.storage.LogStorage;
import com.alipay.sofa.jraft.storage.RaftMetaStorage;
import com.alipay.sofa.jraft.storage.SnapshotStorage;

import java.util.Objects;

/**
 * Weaver 的 JRaft 服务工厂：只替换日志存储实现，其余存储与编解码复用 JRaft 默认实现。
 *
 * <p>替换原因：JRaft 1.3.x 默认日志存储依赖 RocksDB 本地库（JNI），与 Weaver 部署基线冲突；
 * 这里改为返回纯 Java 的 {@link FileLogStorage}，快照存储（LocalSnapshotStorage）、
 * Raft 元数据存储与日志编解码器全部委托给 {@link DefaultJRaftServiceFactory}。</p>
 *
 * <p>线程安全：工厂本身无状态，可在多个 Raft 节点实例间共享。</p>
 */
public final class WeaverJRaftServiceFactory implements JRaftServiceFactory {
    /** JRaft 默认工厂，仅用于委托除日志存储外的其他能力。 */
    private final JRaftServiceFactory delegate = DefaultJRaftServiceFactory.newInstance();

    /**
     * 创建纯 Java 文件日志存储。
     *
     * @param uri         JRaft logUri 目录
     * @param raftOptions Raft 选项
     * @return 文件日志存储实例（尚未 init，由 JRaft 负责初始化）
     */
    @Override
    public LogStorage createLogStorage(String uri, RaftOptions raftOptions) {
        Objects.requireNonNull(uri, "uri");
        return new FileLogStorage(uri, raftOptions);
    }

    /** 委托默认实现创建快照存储（本地文件快照）。 */
    @Override
    public SnapshotStorage createSnapshotStorage(NodeOptions nodeOptions) {
        return delegate.createSnapshotStorage(nodeOptions);
    }

    /** 委托默认实现创建 Raft 元数据存储。 */
    @Override
    public RaftMetaStorage createRaftMetaStorage(String uri, RaftOptions raftOptions) {
        return delegate.createRaftMetaStorage(uri, raftOptions);
    }

    /** 委托默认实现创建日志条目编解码工厂。 */
    @Override
    public LogEntryCodecFactory createLogEntryCodecFactory() {
        return delegate.createLogEntryCodecFactory();
    }
}
