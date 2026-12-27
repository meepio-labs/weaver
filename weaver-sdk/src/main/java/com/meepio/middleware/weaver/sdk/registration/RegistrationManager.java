package com.meepio.middleware.weaver.sdk.registration;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.sdk.session.SessionListener;
import com.meepio.middleware.weaver.sdk.session.SessionManager;
import com.meepio.middleware.weaver.sdk.support.SdkKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

/**
 * 注册管理器：负责批量注册、批量注销、跟踪本客户端所注册的临时实例，并在心跳缺失/断线重连后自动补注册。
 *
 * <p>职责边界：</p>
 * <ul>
 *   <li>只通过 {@link SessionManager} 发送协议帧，不直接接触 gRPC 通道；</li>
 *   <li>维护“已成功注册且被服务端接受”的实例表（内部键 -> 最新注册内容），
 *       注册内容完全相同时由服务端幂等处理，内容变化则触发 METADATA_UPDATE；</li>
 *   <li>实现 {@link SessionListener}：心跳回执中的缺失实例会被异步重新注册；
 *       重连成功后由 SessionManager 立即补发一次心跳，从而自动发现并补齐全部丢失实例；</li>
 *   <li>重注册任务提交到独立 worker 线程执行，绝不在 gRPC 回调线程或心跳调度线程内同步等待注册应答，
 *       避免“回调线程等待自己线程处理的应答”造成死锁。</li>
 * </ul>
 *
 * <p>批量语义：服务端允许部分成功；本类按 HelloAck 返回的 {@code max_register_batch} 自动拆批，
 * 逐条返回 {@link InstanceAck}，只有 {@code accepted=true} 的实例进入跟踪表。</p>
 */
public final class RegistrationManager implements SessionListener {
    /** 日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RegistrationManager.class);

    /** 会话管理器：发送 Register/Deregister 帧。 */
    private final SessionManager sessionManager;
    /** 工作线程池：执行心跳缺失触发的异步补注册。 */
    private final ExecutorService worker;
    /** 已成功注册实例跟踪表：实例内部键 -> 最新注册内容。 */
    private final ConcurrentMap<String, InstanceRegistration> tracked =
            new ConcurrentHashMap<String, InstanceRegistration>();
    /** 正在补注册的实例内部键集合，用于避免多次心跳重复提交同一实例的补注册任务。 */
    private final Set<String> reRegistering = Collections.newSetFromMap(
            new ConcurrentHashMap<String, Boolean>());

    /**
     * 构造注册管理器。
     *
     * @param sessionManager 会话管理器，不能为空
     * @param worker         工作线程池，不能为空
     */
    public RegistrationManager(SessionManager sessionManager, ExecutorService worker) {
        this.sessionManager = Objects.requireNonNull(sessionManager, "sessionManager");
        this.worker = Objects.requireNonNull(worker, "worker");
    }

    /**
     * 批量注册实例：按服务端批次上限自动拆批，逐条返回服务端回执。
     *
     * <p>只有服务端返回 {@code accepted=true} 的实例会被记住，后续用于心跳续租与断线补注册；
     * 同一批中部分实例非法不会影响其它合法实例（部分成功语义由服务端逐条回执）。
     * 若中途发生连接级异常（超时/断线），已完成的批次保留在跟踪表中，调用方可以幂等地重试整个列表。</p>
     *
     * @param instances 注册请求列表，不能为空且元素不能为 null
     * @return 与服务端回执顺序一致的逐实例结果列表（与入参顺序一致）
     * @throws IllegalArgumentException 列表为空或包含 null 元素时
     * @throws RegistryException        会话未连接、RPC 超时、连接断开或服务端返回错误时
     */
    public synchronized List<InstanceAck> register(List<InstanceRegistration> instances) {
        validateRegistrations(instances);
        return sendRegisterBatches(instances);
    }

    /**
     * 批量注销实例：按服务端批次上限自动拆批，逐条返回服务端回执。
     *
     * <p>只有服务端返回 {@code accepted=true} 的实例会从跟踪表移除；未找到或不属于当前会话的实例
     * 返回 {@code accepted=false}（协议无 NOT_FOUND 错误码，统一映射为 INVALID_ARGUMENT）。</p>
     *
     * @param keys 实例键列表，不能为空且元素不能为 null
     * @return 与服务端回执顺序一致的逐实例结果列表（与入参顺序一致）
     * @throws IllegalArgumentException 列表为空或包含 null 元素时
     * @throws RegistryException        会话未连接、RPC 超时、连接断开或服务端返回错误时
     */
    public synchronized List<InstanceAck> deregister(List<InstanceKey> keys) {
        if (keys == null || keys.isEmpty()) {
            throw new IllegalArgumentException("keys must not be empty");
        }
        for (InstanceKey key : keys) {
            if (key == null) {
                throw new IllegalArgumentException("keys must not contain null");
            }
        }
        List<InstanceAck> allAcks = new ArrayList<InstanceAck>(keys.size());
        int maxBatch = Math.max(1, sessionManager.maxRegisterBatch());
        for (int start = 0; start < keys.size(); start += maxBatch) {
            int end = Math.min(keys.size(), start + maxBatch);
            List<InstanceKey> batch = new ArrayList<InstanceKey>(keys.subList(start, end));
            List<InstanceAck> acks = sessionManager.deregister(batch);
            if (acks.size() != batch.size()) {
                throw new RegistryException(ErrorCode.INTERNAL,
                        "deregister ack size mismatch: expected " + batch.size() + ", actual " + acks.size());
            }
            for (int i = 0; i < acks.size(); i++) {
                InstanceAck ack = acks.get(i);
                if (ack.getAccepted()) {
                    // 服务端回执带回被接受的实例键；以该键移除跟踪，避免入参非法时误算内部键。
                    try {
                        tracked.remove(SdkKeys.instanceKeyId(ack.getKey()));
                    } catch (IllegalArgumentException invalid) {
                        try {
                            tracked.remove(SdkKeys.instanceKeyId(batch.get(i)));
                        } catch (IllegalArgumentException ignored) {
                            // 两处键都非法时无需清理：该键从未进入跟踪表。
                        }
                    }
                }
                allAcks.add(ack);
            }
        }
        return allAcks;
    }

    /**
     * 返回当前跟踪的全部实例键，供 SessionManager 组装批量心跳请求。
     *
     * @return 实例键列表（新列表快照，无注册实例时为空列表）
     */
    @Override
    public List<InstanceKey> trackedInstanceKeys() {
        if (tracked.isEmpty()) {
            return Collections.emptyList();
        }
        List<InstanceKey> keys = new ArrayList<InstanceKey>(tracked.size());
        for (InstanceRegistration registration : tracked.values()) {
            try {
                keys.add(SdkKeys.toInstanceKey(registration));
            } catch (IllegalArgumentException invalid) {
                LOGGER.warn("skip invalid tracked registration: {}", invalid.getMessage());
            }
        }
        return keys;
    }

    /**
     * 心跳回执指出缺失实例：异步提交重新注册任务，不阻塞心跳调度线程与 gRPC 回调线程。
     *
     * <p>局部流程：筛选仍在跟踪表且未处于补注册中的实例键 -> 提交 worker 任务 ->
     * worker 按最新注册内容重新注册 -> 无论成功失败都释放“补注册中”标记（失败时保留跟踪记录，
     * 下一次心跳仍会再次收到缺失并重试）。</p>
     *
     * @param missing 缺失实例键列表（不可变副本）
     */
    @Override
    public void onMissingInstances(List<InstanceKey> missing) {
        if (missing == null || missing.isEmpty()) {
            return;
        }
        final List<String> pendingIds = new ArrayList<String>();
        for (InstanceKey key : missing) {
            try {
                String id = SdkKeys.instanceKeyId(key);
                // 只补注册当前仍在跟踪表中的实例；用户已主动注销的实例不应复活。
                if (tracked.containsKey(id) && reRegistering.add(id)) {
                    pendingIds.add(id);
                }
            } catch (IllegalArgumentException invalid) {
                LOGGER.warn("ignore invalid missing instance key: {}", invalid.getMessage());
            }
        }
        if (pendingIds.isEmpty()) {
            return;
        }
        try {
            worker.execute(new Runnable() {
                @Override
                public void run() {
                    reRegisterMissing(pendingIds);
                }
            });
        } catch (RejectedExecutionException rejected) {
            // 客户端关闭期间拒绝任务：释放标记即可，无需重试。
            reRegistering.removeAll(pendingIds);
            LOGGER.debug("skip re-register because worker is shutdown");
        }
    }

    /**
     * 在 worker 线程补注册指定内部键对应的实例。
     *
     * @param keyIds 实例内部键列表
     */
    private synchronized void reRegisterMissing(List<String> keyIds) {
        try {
            List<InstanceRegistration> registrations = new ArrayList<InstanceRegistration>(keyIds.size());
            for (String keyId : keyIds) {
                InstanceRegistration registration = tracked.get(keyId);
                if (registration != null) {
                    registrations.add(registration);
                }
            }
            if (registrations.isEmpty()) {
                return;
            }
            sendRegisterBatches(registrations);
        } catch (RuntimeException failure) {
            // 补注册失败保留跟踪记录，由后续心跳缺失或重连后的立即心跳再次触发。
            LOGGER.warn("re-register missing instances failed: {}", failure.getMessage());
        } finally {
            reRegistering.removeAll(keyIds);
        }
    }

    /** 按服务端最大批次把注册列表拆批发送，并更新跟踪表。 */
    private List<InstanceAck> sendRegisterBatches(List<InstanceRegistration> instances) {
        int maxBatch = Math.max(1, sessionManager.maxRegisterBatch());
        List<InstanceAck> allAcks = new ArrayList<InstanceAck>(instances.size());
        for (int start = 0; start < instances.size(); start += maxBatch) {
            int end = Math.min(instances.size(), start + maxBatch);
            List<InstanceRegistration> batch = new ArrayList<InstanceRegistration>(instances.subList(start, end));
            List<InstanceAck> acks = sessionManager.register(batch);
            if (acks.size() != batch.size()) {
                throw new RegistryException(ErrorCode.INTERNAL,
                        "register ack size mismatch: expected " + batch.size() + ", actual " + acks.size());
            }
            for (int i = 0; i < acks.size(); i++) {
                InstanceAck ack = acks.get(i);
                if (ack.getAccepted()) {
                    // 服务端接受后记住最新注册内容；内部键由 SDK 协议字段规范化生成。
                    tracked.put(SdkKeys.instanceKeyId(batch.get(i)), batch.get(i));
                }
                allAcks.add(ack);
            }
        }
        return allAcks;
    }

    /** 校验注册列表非空且元素非空；字段合法性交给服务端逐条校验以保留部分成功语义。 */
    private static void validateRegistrations(List<InstanceRegistration> instances) {
        if (instances == null || instances.isEmpty()) {
            throw new IllegalArgumentException("instances must not be empty");
        }
        for (InstanceRegistration instance : instances) {
            if (instance == null) {
                throw new IllegalArgumentException("instances must not contain null");
            }
        }
    }
}
