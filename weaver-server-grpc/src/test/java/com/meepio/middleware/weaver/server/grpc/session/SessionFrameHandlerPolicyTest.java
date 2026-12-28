package com.meepio.middleware.weaver.server.grpc.session;

import com.meepio.middleware.weaver.ap.core.api.ApEngine;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.proto.ClientFrame;
import com.meepio.middleware.weaver.proto.Hello;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.Register;
import com.meepio.middleware.weaver.proto.RegisterAck;
import com.meepio.middleware.weaver.proto.ServerFrame;
import com.meepio.middleware.weaver.server.grpc.policy.DataPlanePolicyGuard;
import com.meepio.middleware.weaver.server.grpc.support.RecordingObserver;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 会话帧处理器策略集成单测：批量注册按实例返回部分成功，超配额条目回执 QUOTA_EXCEEDED 且不写入 AP。
 */
class SessionFrameHandlerPolicyTest {

    /** 构造指定服务/端口的 proto 注册条目。 */
    private static com.meepio.middleware.weaver.proto.InstanceRegistration protoRegistration(String host) {
        return com.meepio.middleware.weaver.proto.InstanceRegistration.newBuilder()
                .setServiceKey(com.meepio.middleware.weaver.proto.ServiceKey.newBuilder().setGroup("default")
                        .setNamespace("ns").setServiceName("orders"))
                .setHost(host).setPort(8080).setCluster("default")
                .setProtocol("http").setZone("az").setRegion("bj").setVersion("1.0.0")
                .build();
    }

    /** 配额 maxInstances=2：批量 3 个实例中前 2 个成功、第 3 个返回 QUOTA_EXCEEDED，不中断会话。 */
    @Test
    void registerBatchPartiallySucceedsWhenLocalQuotaExceeded() {
        ManualClock clock = new ManualClock(1_000_000L);
        RegistryConfig config = RegistryConfig.defaults();
        ApEngine engine = new ApEngine("node-a", 1L, config, clock, null);
        Map<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy quota = QuotaPolicy.of("ns", "orders", 2, -1);
        quotas.put(quota.key(), quota);
        final CpViewState state = new CpViewState(1L,
                Collections.<CpServiceKey, CpServiceProjection>emptyMap(),
                Collections.<String, NamespaceConfig>emptyMap(),
                Collections.<String, AclEntry>emptyMap(), quotas);
        DataPlanePolicyGuard guard = new DataPlanePolicyGuard(engine, new java.util.function.Supplier<CpViewState>() {
            @Override
            public CpViewState get() {
                return state;
            }
        });
        RecordingObserver<ServerFrame> observer = new RecordingObserver<ServerFrame>();
        SessionFrameHandler handler = new SessionFrameHandler(engine, config, observer, guard);

        handler.onNext(ClientFrame.newBuilder()
                .setHello(Hello.newBuilder().setProtocolVersion(1).setClientId("policy-client"))
                .build());
        assertThat(observer.values).hasSize(1);

        handler.onNext(ClientFrame.newBuilder().setRegisterReq(Register.newBuilder()
                .setRequestId("req-1")
                .addInstances(protoRegistration("10.0.0.1"))
                .addInstances(protoRegistration("10.0.0.2"))
                .addInstances(protoRegistration("10.0.0.3"))).build());

        assertThat(observer.error).isNull();
        assertThat(observer.values).hasSize(2);
        RegisterAck ack = observer.values.get(1).getRegisterAck();
        assertThat(ack.getResultsCount()).isEqualTo(3);
        InstanceAck first = ack.getResults(0);
        InstanceAck second = ack.getResults(1);
        InstanceAck third = ack.getResults(2);
        assertThat(first.getAccepted()).isTrue();
        assertThat(second.getAccepted()).isTrue();
        assertThat(third.getAccepted()).isFalse();
        assertThat(third.getCode()).isEqualTo(com.meepio.middleware.weaver.proto.ErrorCode.QUOTA_EXCEEDED);
        assertThat(third.getMessage()).contains("maxInstances=2");

        ServiceKey service = ServiceKey.of("ns", "default", "orders");
        assertThat(engine.captureInternalSnapshot(service).records().size()).isEqualTo(2);
    }
}
