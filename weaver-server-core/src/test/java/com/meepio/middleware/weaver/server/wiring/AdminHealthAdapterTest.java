package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.server.admin.health.HealthView;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AdminHealthAdapter} 单测：验证检查项聚合、异常隔离与 ready/status 计算。
 */
class AdminHealthAdapterTest {

    /** 所有启用检查 UP 时 ready=true、status=UP，checks 按名称排序。 */
    @Test
    void allChecksUpMeansReady() {
        ManualClock clock = new ManualClock(9_000_000L);
        List<AdminHealthAdapter.Check> checks = Arrays.asList(
                new AdminHealthAdapter.Check("probe", up(true)),
                new AdminHealthAdapter.Check("grpc", up(true)),
                new AdminHealthAdapter.Check("cp", up(true)));
        AdminHealthAdapter adapter = new AdminHealthAdapter("node-a", clock, checks);

        HealthView view = adapter.snapshot();
        assertThat(view.nodeId()).isEqualTo("node-a");
        assertThat(view.alive()).isTrue();
        assertThat(view.ready()).isTrue();
        assertThat(view.status()).isEqualTo("UP");
        assertThat(view.checks().keySet()).containsExactly("cp", "grpc", "probe");
        assertThat(view.checks().values()).containsOnly("UP");
        assertThat(view.capturedAtMs()).isEqualTo(9_000_000L);
    }

    /** 任一检查 DOWN 或抛异常都收敛为 DOWN，且不中断其它检查采集。 */
    @Test
    void downOrThrowingCheckMakesNotReadyWithoutPropagating() {
        ManualClock clock = new ManualClock(9_000_000L);
        List<AdminHealthAdapter.Check> checks = Arrays.asList(
                new AdminHealthAdapter.Check("grpc", up(true)),
                new AdminHealthAdapter.Check("cp", up(false)),
                new AdminHealthAdapter.Check("probe", new BooleanSupplier() {
                    @Override
                    public boolean getAsBoolean() {
                        throw new IllegalStateException("boom");
                    }
                }));
        AdminHealthAdapter adapter = new AdminHealthAdapter("node-b", clock, checks);

        HealthView view = adapter.snapshot();
        assertThat(view.alive()).isTrue();
        assertThat(view.ready()).isFalse();
        assertThat(view.status()).isEqualTo("DOWN");
        assertThat(view.checks().get("grpc")).isEqualTo("UP");
        assertThat(view.checks().get("cp")).isEqualTo("DOWN");
        assertThat(view.checks().get("probe")).isEqualTo("DOWN");

        // 无检查列表时始终 ready。
        assertThat(new AdminHealthAdapter("node-c", clock, Collections.<AdminHealthAdapter.Check>emptyList())
                .snapshot().ready()).isTrue();
    }

    /** 构造固定返回值的 BooleanSupplier。 */
    private static BooleanSupplier up(final boolean value) {
        return new BooleanSupplier() {
            @Override
            public boolean getAsBoolean() {
                return value;
            }
        };
    }
}
