package com.meepio.middleware.weaver.server.bootstrap;

import com.meepio.middleware.weaver.foundation.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;
import java.util.Objects;

/**
 * 节点启动引导：在配置了 {@code dataDir} 时读取/推进持久化 epoch 水位并回填为最终启动选项。
 *
 * <p>职责边界：本类只做启动期一次性的 epoch/upEpoch 解析与落盘，不启动任何服务组件；
 * 具体文件读写与回退保护由 {@link NodeEpochStore} 完成。未配置 {@code dataDir} 时原样返回选项，
 * 兼容测试与临时单节点运行。</p>
 *
 * <p>线程安全：无共享可变状态，仅在进程启动阶段调用一次。</p>
 *
 * @since 0.1.0
 */
public final class NodeEpochBootstrap {
    /** 启动引导日志入口。 */
    private static final Logger LOG = LoggerFactory.getLogger(NodeEpochBootstrap.class);

    /** 工具类，禁止实例化。 */
    private NodeEpochBootstrap() {
    }

    /**
     * 解析节点 epoch 水位并返回最终启动选项。
     *
     * <p>执行流程：</p>
     * <ol>
     *   <li>若 {@code options.dataDir()} 为空，直接返回原选项；</li>
     *   <li>打开 {@link NodeEpochStore}，按「是否显式指定 epoch/upEpoch」调用 {@code allocate}；</li>
     *   <li>成功后将最终 {@code epoch/upEpoch} 回填为新选项，并记录首次创建或水位推进日志；</li>
     *   <li>数据目录归属冲突、epoch/upEpoch 回退、状态文件损坏或落盘失败时抛出
     *       {@link IllegalStateException}，由进程入口打印错误并退出，禁止以不合法 epoch 启动。</li>
     * </ol>
     *
     * @param options 启动选项，不能为空
     * @param clock   注入时钟（自动分配 epoch 与记录更新时间），不能为空
     * @return 回填 epoch 水位后的启动选项
     */
    public static ServerOptions resolve(ServerOptions options, Clock clock) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(clock, "clock");
        if (options.dataDir() == null) {
            return options;
        }
        NodeEpochStore store = NodeEpochStore.open(Paths.get(options.dataDir()));
        Long requestedEpoch = options.epochExplicit() ? Long.valueOf(options.epoch()) : null;
        Long requestedUpEpoch = options.upEpochExplicit() ? Long.valueOf(options.upEpoch()) : null;
        NodeEpochStore.NodeEpochAllocation allocation = store.allocate(options.nodeId(), requestedEpoch,
                requestedUpEpoch, clock.currentTimeMillis());
        NodeEpochStore.NodeEpochState current = allocation.current();
        if (allocation.created()) {
            LOG.info("initialized node epoch state: nodeId={}, epoch={}, upEpoch={}, file={}",
                    current.nodeId(), current.epoch(), current.upEpoch(), store.stateFile());
        } else {
            NodeEpochStore.NodeEpochState previous = allocation.previous();
            LOG.info("advanced node epoch state: nodeId={}, epoch {}->{}, upEpoch {}->{}, file={}",
                    current.nodeId(), previous.epoch(), current.epoch(), previous.upEpoch(), current.upEpoch(),
                    store.stateFile());
        }
        return options.withEpochResolution(current.epoch(), current.upEpoch());
    }
}
