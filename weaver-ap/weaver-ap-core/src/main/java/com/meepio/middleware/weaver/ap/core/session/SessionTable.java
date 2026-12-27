package com.meepio.middleware.weaver.ap.core.session;

import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.ap.model.session.SessionState;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 接入节点运行时会话表：管理临时实例的接入会话生命周期。
 * <p>
 * 锁层级约束（设计文档 §20 并发模型）：会话表锁是锁层级中最外层，持有期间<strong>禁止</strong>
 * 调用服务分片操作、RPC、磁盘 IO 或任何可能阻塞的逻辑，避免与分片锁形成反向依赖死锁。
 * 典型用法：本类只负责“认领会话”产出一份 {@link SessionExpiry} 列表，
 * 释放锁后再由上层逐个实例执行条件删除。
 * <p>
 * 会话状态机：
 * <ul>
 *   <li>{@link #open}：新建 ACTIVE 会话；</li>
 *   <li>{@link #markDisconnected}：流断开 → DISCONNECTED，记录宽限期截止时间与断开 HLC；</li>
 *   <li>{@link #resume}：宽限期内带正确 token 重连 → ACTIVE 并轮换 token；</li>
 *   <li>{@link #claimDueGrace}/{@link #claimDueTtl}：认领到期会话并移出活动表，返回待条件删除的实例。</li>
 * </ul>
 * 所有公有方法均为 {@code synchronized}，保证单节点内会话状态变更串行、无撕裂。
 */
public final class SessionTable {
    /** 本接入节点（源节点）ID，新开会话时写入 SessionInfo。 */
    private final String localSourceNodeId;
    /** 本节点启动 epoch，用于隔离重启前的旧会话引用。 */
    private final long localEpoch;
    /** 全局配置（宽限期、TTL 等时间参数）。 */
    private final RegistryConfig config;
    /** 会话 ID 与 resumeToken 生成器，可注入以便测试确定性。 */
    private final IdGenerator ids;
    /** sessionId → 会话可变运行时条目。仅在 synchronized 方法内访问。 */
    private final Map<String, SessionEntry> sessions = new HashMap<String, SessionEntry>();

    /** 构造会话表，所有依赖要求非空。 */
    public SessionTable(String localSourceNodeId, long localEpoch, RegistryConfig config, IdGenerator ids) {
        this.localSourceNodeId = Objects.requireNonNull(localSourceNodeId, "localSourceNodeId");
        this.localEpoch = localEpoch;
        this.config = Objects.requireNonNull(config, "config");
        this.ids = Objects.requireNonNull(ids, "ids");
    }

    /**
     * 新建一个 ACTIVE 会话并写入会话表。
     *
     * @param nowMs 当前逻辑时间（毫秒），同时作为创建时间与初始心跳时间，
     *              TTL 兜底扫描据此判定会话是否过期
     */
    public synchronized SessionInfo open(long nowMs) {
        String sessionId = ids.newSessionId();
        String token = ids.newResumeToken();
        SessionEntry entry = new SessionEntry(sessionId, localSourceNodeId, localEpoch, token, nowMs);
        sessions.put(sessionId, entry);
        return entry.toInfo();
    }

    /**
     * 尝试恢复断线会话；成功时轮换 resumeToken，旧 token 立即失效。
     * <p>
     * 返回 null 覆盖所有失败场景（会话不存在/已关闭、状态不是 DISCONNECTED、token 不匹配、
     * 宽限期已过）。注意宽限期已过时不在这里删除会话条目，而是保留状态让
     * {@link #claimDueGrace(long)} 负责认领并条件删除其绑定实例，避免实例泄漏。
     * 调用方拿到 null 后按协议新建会话（resumed=false，code=OK），不返回 SESSION_NOT_FOUND。
     */
    public synchronized SessionInfo resume(String sessionId, String resumeToken, long nowMs) {
        if (sessionId == null || resumeToken == null) {
            return null;
        }
        SessionEntry entry = sessions.get(sessionId);
        if (entry == null || entry.state == SessionState.CLOSED) {
            return null;
        }
        if (entry.state != SessionState.DISCONNECTED || !entry.resumeToken.equals(resumeToken)) {
            return null;
        }
        if (nowMs > entry.graceDeadlineMs) {
            // Leave the entry for claimDueGrace so its bound instances are conditionally deleted.
            return null;
        }
        entry.resumeToken = ids.newResumeToken();
        entry.state = SessionState.ACTIVE;
        entry.disconnectedAtMs = 0L;
        entry.graceDeadlineMs = 0L;
        entry.disconnectHlc = null;
        entry.lastHeartbeatMs = nowMs;
        return entry.toInfo();
    }

    /**
     * 标记会话连接断开并进入宽限期：记录断开时刻、宽限期截止时间与断开 HLC。
     * 已关闭或不存在的会话直接忽略（幂等）。
     */
    public synchronized void markDisconnected(String sessionId, long nowMs, Hlc disconnectHlc) {
        SessionEntry entry = sessions.get(sessionId);
        if (entry == null || entry.state == SessionState.CLOSED) {
            return;
        }
        entry.state = SessionState.DISCONNECTED;
        entry.disconnectedAtMs = nowMs;
        entry.graceDeadlineMs = nowMs + config.disconnectGraceMs();
        entry.disconnectHlc = disconnectHlc;
    }

    /**
     * 客户端显式 Close：立即把会话置为 CLOSED 并移出活动表，返回一次性清理凭据。
     * <p>
     * 与 {@link #markDisconnected} 的差异：Close 不进入宽限期，调用方应立即按
     * {@code CLIENT_CLOSE} 对绑定实例执行条件删除；会话不存在或已关闭时返回 null（幂等）。
     *
     * @param sessionId 会话 ID
     * @param closeHlc  关闭时刻分配的 HLC，用作条件删除版本，必须晚于记录当前事件版本
     * @param reason    删除原因（协议 Close 固定传 CLIENT_CLOSE）
     * @return 清理凭据；会话不存在/已关闭时为 null
     */
    public synchronized SessionExpiry close(String sessionId, Hlc closeHlc, DeleteReason reason) {
        Objects.requireNonNull(closeHlc, "closeHlc");
        Objects.requireNonNull(reason, "reason");
        SessionEntry entry = sessions.remove(sessionId);
        if (entry == null || entry.state == SessionState.CLOSED) {
            return null;
        }
        entry.state = SessionState.CLOSED;
        return new SessionExpiry(entry.sessionId, entry.sourceNodeId, entry.localEpoch,
                entry.ownedKeys, closeHlc, reason);
    }

    /**
     * 会话心跳续租：只有 ACTIVE 会话可以续租，刷新 {@code lastHeartbeatMs}。
     * 注意心跳是纯续租，不产生 changeId，也不触碰实例账本。
     *
     * @return 续租后的会话快照；会话不存在或非 ACTIVE 时返回 null
     */
    public synchronized SessionInfo heartbeat(String sessionId, long nowMs) {
        SessionEntry entry = sessions.get(sessionId);
        if (entry == null || entry.state != SessionState.ACTIVE) {
            return null;
        }
        entry.lastHeartbeatMs = nowMs;
        return entry.toInfo();
    }

    /**
     * 将实例键绑定到指定会话，供断线/TTL 清理时找回归属实例。
     * 只有 ACTIVE 会话允许绑定，DISCONNECTED/CLOSED 会话返回 false 拒绝绑定。
     */
    public synchronized boolean bind(String sessionId, InstanceKey key) {
        SessionEntry entry = sessions.get(sessionId);
        if (entry == null || entry.state != SessionState.ACTIVE) {
            return false;
        }
        entry.ownedKeys.add(key);
        return true;
    }

    /** 解除实例与会话的绑定（主动注销实例时调用），会话不存在则忽略。 */
    public synchronized void unbind(String sessionId, InstanceKey key) {
        SessionEntry entry = sessions.get(sessionId);
        if (entry != null) {
            entry.ownedKeys.remove(key);
        }
    }

    /** 查询会话当前快照，不存在返回 null。 */
    public synchronized SessionInfo get(String sessionId) {
        SessionEntry entry = sessions.get(sessionId);
        return entry == null ? null : entry.toInfo();
    }

    /** 返回某个会话已绑定的实例键不可变副本，供诊断或条件删除；不存在返回空集合。 */
    public synchronized Set<InstanceKey> ownedKeys(String sessionId) {
        SessionEntry entry = sessions.get(sessionId);
        if (entry == null) {
            return java.util.Collections.emptySet();
        }
        return java.util.Collections.unmodifiableSet(new LinkedHashSet<InstanceKey>(entry.ownedKeys));
    }

    /**
     * Fast path：认领宽限期已到的 DISCONNECTED 会话（{@code nowMs >= graceDeadlineMs}）。
     * <p>
     * 处理步骤：
     * <ol>
     *   <li>先把会话状态置为 CLOSED，并生成 {@link SessionExpiry}（携带会话归属信息、
     *       绑定实例集合、删除 HLC 与删除原因 SESSION_GRACE_EXPIRED）；</li>
     *   <li>记录待移除的 sessionId，遍历结束后从活动表删除，避免遍历时修改 Map；</li>
     *   <li>返回的列表由调用方在锁外逐个执行条件删除并生成墓碑。</li>
     * </ol>
     * 删除 HLC 优先使用断开时记录的 HLC，缺失时退化为以断开时间与本地节点 ID 构造。
     */
    public synchronized List<SessionExpiry> claimDueGrace(long nowMs) {
        List<SessionExpiry> result = new ArrayList<SessionExpiry>();
        List<String> toRemove = new ArrayList<String>();
        for (Map.Entry<String, SessionEntry> e : sessions.entrySet()) {
            SessionEntry entry = e.getValue();
            if (entry.state == SessionState.DISCONNECTED && nowMs >= entry.graceDeadlineMs) {
                entry.state = SessionState.CLOSED;
                Hlc hlc = entry.disconnectHlc != null ? entry.disconnectHlc
                        : Hlc.of(entry.disconnectedAtMs, 0L, localSourceNodeId);
                result.add(new SessionExpiry(entry.sessionId, entry.sourceNodeId, entry.localEpoch,
                        entry.ownedKeys, hlc, DeleteReason.SESSION_GRACE_EXPIRED));
                toRemove.add(entry.sessionId);
            }
        }
        for (String id : toRemove) {
            sessions.remove(id);
        }
        return result;
    }

    /**
     * Slow path：全局 TTL 兜底扫描，捕获会话静默或客户端完全失联（例如 TCP 半开、重连风暴）。
     * <p>
     * 判定条件：会话未关闭且 {@code nowMs - lastHeartbeatMs > sessionTtlMs}。
     * 关键设计：删除事件使用调用方传入的“扫描时刻 HLC”而不是最后一次心跳时间——
     * 如果使用旧心跳时间，最后心跳之后发生的元数据更新会让实例事件版本比删除 HLC 更新，
     * 条件删除被 LWW 跳过，而会话条目已被移除，实例将永久泄漏。改用扫描时刻 HLC 保证
     * 条件删除必然晚于旧更新，从而正确清理。
     */
    public synchronized List<SessionExpiry> claimDueTtl(long nowMs, Hlc expiryHlc) {
        Objects.requireNonNull(expiryHlc, "expiryHlc");
        List<SessionExpiry> result = new ArrayList<SessionExpiry>();
        List<String> toRemove = new ArrayList<String>();
        for (Map.Entry<String, SessionEntry> e : sessions.entrySet()) {
            SessionEntry entry = e.getValue();
            if (entry.state != SessionState.CLOSED && nowMs - entry.lastHeartbeatMs > config.sessionTtlMs()) {
                entry.state = SessionState.CLOSED;
                result.add(new SessionExpiry(entry.sessionId, entry.sourceNodeId, entry.localEpoch,
                        entry.ownedKeys, expiryHlc, DeleteReason.SESSION_TTL_EXPIRED));
                toRemove.add(entry.sessionId);
            }
        }
        for (String id : toRemove) {
            sessions.remove(id);
        }
        return result;
    }

    /** 当前活动会话数量（含 DISCONNECTED），用于监控与测试。 */
    public synchronized int size() {
        return sessions.size();
    }

    /**
     * 捕获全部会话的只读快照（按会话 ID 稳定排序），供管理面查询与会话指标使用。
     *
     * <p>返回的 {@link SessionInfo} 是会话表内部条目的不可变投影；管理面使用时不读取
     * {@code resumeToken}。排序结果不包含任何内部可变引用，调用方无需持有会话表锁。</p>
     *
     * @return 会话信息列表副本（永不为 null）
     */
    public synchronized List<SessionInfo> sessionsSnapshot() {
        List<SessionInfo> result = new ArrayList<SessionInfo>(sessions.size());
        for (SessionEntry entry : sessions.values()) {
            result.add(entry.toInfo());
        }
        // 按 sessionId 字典序排序，保证管理面分页与测试断言稳定。
        java.util.Collections.sort(result, new java.util.Comparator<SessionInfo>() {
            @Override
            public int compare(SessionInfo a, SessionInfo b) {
                return a.sessionId().compareTo(b.sessionId());
            }
        });
        return result;
    }

    /**
     * 会话表内部可变条目：只有 SessionTable 的同步方法会读写它，
     * 对外始终通过 {@link #toInfo()} 转换为不可变 {@link SessionInfo}。
     */
    private static final class SessionEntry {
        /** 会话 ID（不可变）。 */
        final String sessionId;
        /** 会话所属源节点 ID（不可变）。 */
        final String sourceNodeId;
        /** 会话 epoch（不可变）。 */
        final long localEpoch;
        /** 会话创建时间（不可变）。 */
        final long createdAtMs;
        /** 会话绑定的实例键集合，按插入顺序去重。 */
        final Set<InstanceKey> ownedKeys = new LinkedHashSet<InstanceKey>();
        /** 当前重连 token，每次 resume 成功轮换。 */
        String resumeToken;
        /** 会话状态，初始为 ACTIVE。 */
        SessionState state = SessionState.ACTIVE;
        /** 最近一次心跳续租时间。 */
        long lastHeartbeatMs;
        /** 最近断开时间；0 表示当前未断开。 */
        long disconnectedAtMs;
        /** 宽限期截止时间；0 表示未处于宽限期。 */
        long graceDeadlineMs;
        /** 断开时用于条件删除的 HLC，可能为 null。 */
        Hlc disconnectHlc;

        /** 创建 ACTIVE 条目，创建时间与初始心跳时间均为 nowMs。 */
        SessionEntry(String sessionId, String sourceNodeId, long localEpoch, String resumeToken, long nowMs) {
            this.sessionId = sessionId;
            this.sourceNodeId = sourceNodeId;
            this.localEpoch = localEpoch;
            this.resumeToken = resumeToken;
            this.createdAtMs = nowMs;
            this.lastHeartbeatMs = nowMs;
        }

        /** 生成对外的不可变会话视图。 */
        SessionInfo toInfo() {
            return new SessionInfo(sessionId, sourceNodeId, localEpoch, resumeToken, state, createdAtMs,
                    lastHeartbeatMs, disconnectedAtMs, graceDeadlineMs);
        }
    }
}
