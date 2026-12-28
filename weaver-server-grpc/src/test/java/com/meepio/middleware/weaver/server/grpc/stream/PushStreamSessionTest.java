package com.meepio.middleware.weaver.server.grpc.stream;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.push.subscription.SubscriptionRegistry;
import com.meepio.middleware.weaver.ap.push.view.ClientInstanceView;
import com.meepio.middleware.weaver.ap.push.view.ClientServiceSnapshot;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.proto.ServicePush;
import com.meepio.middleware.weaver.server.grpc.support.RecordingObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 推送流会话单测：覆盖队列溢出转 needSnapshot 通知、激活前沿用更新的暂存快照、
 * 终止后幂等忽略推送与注册表清理、发送异常终止会话。
 */
class PushStreamSessionTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = ServiceKey.of("ns", "default", "orders");

    /** 手动执行的线程池：把任务收集起来由测试显式触发，保证发送时机完全确定。 */
    private static final class ManualExecutor implements Executor {
        /** 待执行任务队列。 */
        final List<Runnable> tasks = new ArrayList<Runnable>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        /** 依次执行完当前所有任务（任务内部可能追加新任务）。 */
        void runAll() {
            while (!tasks.isEmpty()) {
                tasks.remove(0).run();
            }
        }
    }

    /** 构造空实例列表的指定版本快照。 */
    private static ClientServiceSnapshot snapshot(long apRev, long cpRev) {
        return new ClientServiceSnapshot(SERVICE, apRev, cpRev,
                Collections.<ClientInstanceView>emptyList(), "digest-" + apRev);
    }

    /** 验证：队列满时清空积压并在下一轮只发送 need_snapshot=true 的轻量通知帧。 */
    @Test
    void overflowSendsNeedSnapshotNotificationInsteadOfBacklog() {
        RegistryConfig config = RegistryConfig.builder().pushQueueMaxFrames(1).snapshotChunkBytes(64).build();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        RecordingObserver<ServicePush> observer = new RecordingObserver<ServicePush>();
        ManualExecutor executor = new ManualExecutor();
        PushStreamSession session = new PushStreamSession("sub-1", SERVICE, observer, registry, config, executor);
        registry.add(session);
        session.activate(snapshot(1L, 0L));
        executor.runAll();
        assertThat(observer.values).hasSize(1);
        assertThat(observer.values.get(0).getApRev()).isEqualTo(1L);
        assertThat(observer.values.get(0).getNeedSnapshot()).isFalse();

        // 队列上限为 1：第二个快照入队，第三个快照触发溢出清空并切换 needSnapshot 模式。
        session.offer(snapshot(2L, 0L));
        session.offer(snapshot(3L, 0L));
        assertThat(session.isNeedSnapshotPending()).isTrue();
        assertThat(session.queuedSnapshots()).isZero();

        executor.runAll();

        assertThat(observer.values).hasSize(2);
        ServicePush notification = observer.values.get(1);
        assertThat(notification.getNeedSnapshot()).isTrue();
        assertThat(notification.hasSnapshot()).isFalse();
        assertThat(notification.getApRev()).isEqualTo(3L);
        assertThat(notification.getViewDigest()).isEqualTo("digest-3");
        assertThat(session.isNeedSnapshotPending()).isFalse();
    }

    /** 队列溢出触发 need_snapshot 降级时，按触发次数累计 push_need_snapshot_total 指标。 */
    @Test
    void overflowIncrementsNeedSnapshotMetric() {
        RegistryConfig config = RegistryConfig.builder().pushQueueMaxFrames(1).snapshotChunkBytes(64).build();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        RecordingObserver<ServicePush> observer = new RecordingObserver<ServicePush>();
        ManualExecutor executor = new ManualExecutor();
        MetricsRegistry metrics = new MetricsRegistry();
        PushStreamSession session = new PushStreamSession("sub-metrics", SERVICE, observer, registry, config,
                executor, metrics);
        registry.add(session);
        session.activate(snapshot(1L, 0L));
        executor.runAll();
        assertThat(metrics.value(MetricNames.PUSH_NEED_SNAPSHOT_TOTAL)).isEqualTo(0L);

        // 第二条进入队列，第三条触发溢出 → 计数 +1；发送 needSnapshot 帧后再次溢出再 +1。
        session.offer(snapshot(2L, 0L));
        session.offer(snapshot(3L, 0L));
        assertThat(metrics.value(MetricNames.PUSH_NEED_SNAPSHOT_TOTAL)).isEqualTo(1L);
        executor.runAll();
        session.offer(snapshot(4L, 0L));
        session.offer(snapshot(5L, 0L));
        assertThat(metrics.value(MetricNames.PUSH_NEED_SNAPSHOT_TOTAL)).isEqualTo(2L);
    }

    /** 验证：激活前暂存的更新若版本高于基线，则首帧直接发送更新后的快照，避免旧基线覆盖新状态。 */
    @Test
    void activationPrefersNewerPendingSnapshotOverBaseline() {
        RegistryConfig config = RegistryConfig.defaults();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        RecordingObserver<ServicePush> observer = new RecordingObserver<ServicePush>();
        ManualExecutor executor = new ManualExecutor();
        PushStreamSession session = new PushStreamSession("sub-2", SERVICE, observer, registry, config, executor);
        registry.add(session);

        // 会话尚未激活时先收到新版本，激活时传入的是较旧的基线。
        session.offer(snapshot(5L, 0L));
        session.activate(snapshot(3L, 0L));
        executor.runAll();

        assertThat(observer.values).isNotEmpty();
        // 分片帧均属于版本 5，且没有额外发送旧版本 3。
        for (ServicePush frame : observer.values) {
            assertThat(frame.getApRev()).isEqualTo(5L);
            assertThat(frame.getNeedSnapshot()).isFalse();
        }
    }

    /** 验证：终止会话后从注册表移除、清空队列，后续 offer 幂等忽略。 */
    @Test
    void terminateRemovesSubscriberAndIgnoresLaterOffers() {
        RegistryConfig config = RegistryConfig.defaults();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        RecordingObserver<ServicePush> observer = new RecordingObserver<ServicePush>();
        ManualExecutor executor = new ManualExecutor();
        PushStreamSession session = new PushStreamSession("sub-3", SERVICE, observer, registry, config, executor);
        registry.add(session);

        session.terminate();
        session.offer(snapshot(1L, 0L));
        executor.runAll();

        assertThat(session.isTerminated()).isTrue();
        assertThat(registry.size()).isZero();
        assertThat(session.queuedSnapshots()).isZero();
        assertThat(observer.values).isEmpty();
    }

    /** 验证：发送 onNext 抛异常时终止会话并移除订阅，避免慢/坏连接残留。 */
    @Test
    void sendFailureTerminatesSessionAndRemovesSubscription() {
        RegistryConfig config = RegistryConfig.defaults();
        SubscriptionRegistry registry = new SubscriptionRegistry();
        final List<Throwable> errors = new ArrayList<Throwable>();
        StreamObserver<ServicePush> failingObserver = new StreamObserver<ServicePush>() {
            @Override
            public void onNext(ServicePush value) {
                throw new IllegalStateException("connection reset");
            }

            @Override
            public void onError(Throwable t) {
                errors.add(t);
            }

            @Override
            public void onCompleted() {
                // 测试不关心完成回调。
            }
        };
        ManualExecutor executor = new ManualExecutor();
        PushStreamSession session = new PushStreamSession("sub-4", SERVICE, failingObserver, registry,
                config, executor);
        registry.add(session);
        session.activate(snapshot(1L, 0L));

        executor.runAll();

        assertThat(session.isTerminated()).isTrue();
        assertThat(registry.size()).isZero();
        assertThat(errors).hasSize(1);
    }
}
