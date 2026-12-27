package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.health.HealthPort;
import com.meepio.middleware.weaver.server.admin.health.HealthView;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/**
 * 管理面健康/就绪端口适配器：聚合组合根中已启用组件的就绪状态为 {@link HealthView}。
 *
 * <p>设计约束：</p>
 * <ul>
 *   <li>只做只读状态读取，不触发组件初始化、不阻塞等待锁或 RPC；</li>
 *   <li>仅聚合已启用的组件检查（gRPC、可选 CP Raft、可选集群运行时、可选主动探测调度）；</li>
 *   <li>任一启用组件未就绪则整体 {@code ready=false}；<br>
 *       单个检查抛异常按 DOWN 处理并继续采集其它检查，保证探针接口本身不 500；</li>
 *   <li>liveness 反映进程/管理面存活（能响应即为 true），readiness 反映依赖组件是否全部就绪。</li>
 * </ul>
 *
 * <p>线程安全：检查列表不可变；每个检查通过 {@link BooleanSupplier} 读取组件当前状态。</p>
 *
 * @since 0.1.0
 */
public final class AdminHealthAdapter implements HealthPort {
    /** 节点 ID（展示标识）。 */
    private final String nodeId;
    /** 注入时钟（采集时间）。 */
    private final Clock clock;
    /** 已启用组件的就绪检查列表（不可变）。 */
    private final List<Check> checks;

    /**
     * 构造健康适配器。
     *
     * @param nodeId 节点 ID，不能为空
     * @param clock  注入时钟，不能为空
     * @param checks 检查列表，可为 null/空（无检查时始终 ready）
     */
    public AdminHealthAdapter(String nodeId, Clock clock, List<Check> checks) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        this.nodeId = nodeId;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.checks = checks == null ? Collections.<Check>emptyList()
                : Collections.unmodifiableList(new ArrayList<Check>(checks));
    }

    /**
     * 采集当前健康/就绪视图。
     *
     * <p>流程：按检查名有序遍历全部检查 → 调用 {@link BooleanSupplier}（异常按 DOWN）→
     * 汇总 ready 与 UP/DOWN 状态 → 填充采集时间。</p>
     *
     * @return 健康视图，永不为 null
     */
    @Override
    public HealthView snapshot() {
        TreeMap<String, String> results = new TreeMap<String, String>();
        boolean ready = true;
        for (Check check : checks) {
            boolean up;
            try {
                up = check.up.getAsBoolean();
            } catch (RuntimeException e) {
                // 单检查异常不能放大为探针接口异常，按未就绪处理并继续采集其它检查。
                up = false;
            }
            results.put(check.name, up ? HealthView.STATUS_UP : HealthView.STATUS_DOWN);
            if (!up) {
                ready = false;
            }
        }
        return new HealthView(nodeId, true, ready,
                ready ? HealthView.STATUS_UP : HealthView.STATUS_DOWN, results, clock.currentTimeMillis());
    }

    /**
     * 单个组件就绪检查定义。
     */
    public static final class Check {
        /** 检查名（如 grpc/cp/cluster/probe）；同时作为返回 JSON checks 的键。 */
        private final String name;
        /** 就绪状态读取器：true 表示 UP，false 表示 DOWN。 */
        private final BooleanSupplier up;

        /**
         * 构造检查项。
         *
         * @param name 检查名，不能为空
         * @param up   就绪状态读取器，不能为空
         */
        public Check(String name, BooleanSupplier up) {
            if (name == null || name.trim().isEmpty()) {
                throw new IllegalArgumentException("check name must not be empty");
            }
            this.name = name.trim();
            this.up = Objects.requireNonNull(up, "up");
        }

        /** @return 检查名 */
        public String name() {
            return name;
        }
    }
}
