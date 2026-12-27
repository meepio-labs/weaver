package com.meepio.middleware.weaver.server;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.time.SystemClock;
import com.meepio.middleware.weaver.server.bootstrap.DiscoveryNodeServer;
import com.meepio.middleware.weaver.server.bootstrap.NodeEpochBootstrap;
import com.meepio.middleware.weaver.server.bootstrap.ServerArgs;
import com.meepio.middleware.weaver.server.bootstrap.ServerOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Weaver Discovery Node 进程入口：解析命令行、装配并启动 {@link DiscoveryNodeServer}，阻塞到进程退出。
 *
 * <p>参数见 {@link ServerArgs}；不带 {@code --epoch} 时使用启动时刻毫秒时间戳作为默认 epoch，
 * 保证单节点重复启动时 epoch 单调递增。配置 {@code --seed} 后进入多节点集群模式，
 * 装配 SWIM 成员探测与 AP 变更同步（详见 {@code ClusterRuntime}）。
 *
 * <p>退出流程：注册 JVM shutdown hook 调用 {@link DiscoveryNodeServer#stop()}，
 * 先优雅关闭 gRPC 再停止后台调度，避免处理中断导致状态清理一半。</p>
 */
public final class WeaverServerMain {
    /** 进程日志入口；避免在业务类中散落日志获取。 */
    private static final Logger LOG = LoggerFactory.getLogger(WeaverServerMain.class);

    private WeaverServerMain() {
    }

    /**
     * 进程主入口。
     *
     * @param args 命令行参数（{@code --node-id} 必填）
     */
    public static void main(String[] args) {
        final ServerOptions options;
        try {
            // 默认 epoch 用注入的 SystemClock 生成：仍是启动时刻时间戳，且不直接调用系统时钟 API。
            ServerOptions parsed = ServerArgs.parse(args, RegistryConfig.defaults(),
                    SystemClock.INSTANCE.currentTimeMillis());
            // 配置 dataDir 时解析持久化 epoch 水位（自动单调递增 / 显式回退拒绝 / 数据目录与 nodeId 绑定）。
            options = NodeEpochBootstrap.resolve(parsed, SystemClock.INSTANCE);
        } catch (IllegalArgumentException invalid) {
            LOG.error("invalid server arguments: {}", invalid.getMessage());
            LOG.error("usage: [--config <path>] --node-id <id> [--port <port>] [--host <host>] [--epoch <epoch>]"
                    + " [--data-dir <path>]"
                    + " [--advertise-host <host>] [--up-epoch <upEpoch>] [--seed <nodeId=host:port>]..."
                    + " [--cp <true|false> --cp-data-dir <path> --cp-peer-id <host:port>"
                    + " [--cp-group-id <id>] [--cp-peer <host:port>]...]"
                    + " [--admin-http <true|false>] [--admin-host <host>] [--admin-port <port>]"
                    + " [--admin-token <principalId:role:token>]...");
            System.exit(2);
            return;
        } catch (IllegalStateException invalidEpoch) {
            // epoch 水位持久化失败/回退/数据目录归属冲突属于不可自动恢复的启动拒绝，明确提示运维处理。
            LOG.error("failed to initialize node epoch state: {}", invalidEpoch.getMessage());
            System.exit(2);
            return;
        }
        final DiscoveryNodeServer server = new DiscoveryNodeServer(options);
        Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
            @Override
            public void run() {
                server.stop();
            }
        }, "weaver-shutdown"));
        try {
            server.start();
            LOG.info("Weaver discovery node started: nodeId={}, epoch={}, listen={}:{}",
                    options.nodeId(), options.epoch(), options.host(), server.port());
            if (options.cpEnabled()) {
                LOG.info("Weaver CP control plane enabled: groupId={}, cpPeerId={}, cpPeers={}, cpDataDir={}",
                        options.cpGroupId(), options.cpPeerId(), options.cpPeers(), options.cpDataDir());
            }
            if (options.adminEnabled()) {
                LOG.info("Weaver admin http enabled: listen={}:{}", options.adminHost(), server.adminPort());
            }
            server.awaitTermination();
        } catch (RuntimeException failed) {
            LOG.error("Weaver discovery node failed to start", failed);
            server.stop();
            System.exit(1);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            server.stop();
        }
    }
}
