package com.meepio.middleware.weaver.sdk.view;

import com.meepio.middleware.weaver.foundation.version.ViewVersion;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.proto.ServiceView;

import java.util.List;
import java.util.Objects;

/**
 * SDK 本地持有的服务视图快照：完整 proto {@link ServiceView} + 连接内版本二元组 + 视图摘要。
 *
 * <p>语义边界（与设计基线 §9 对齐）：</p>
 * <ul>
 *   <li>这是业务可见的客户端合并视图（对应术语 {@code ClientServiceSnapshot} 的 SDK 投影），
 *       不包含 anchor、epoch/seq、墓碑、健康 overlay 明细等内部元数据；</li>
 *   <li>版本二元组 {@code (apRev, cpRev)} <b>只在同一个接入节点、同一条客户端连接内</b>有效；
 *       连接切换或重连后，SDK 会丢弃旧版本并以新连接首帧快照重新建立基线；</li>
 *   <li>不可变对象：构造后可在多个线程和监听器之间安全共享。</li>
 * </ul>
 */
public final class ServiceViewSnapshot {
    /**
     * 视图来源：区分在线快照与本地磁盘缓存加载的陈旧视图。
     *
     * <p>磁盘加载的视图固定标记为 {@link #DISK} 且 {@code stale=true}，只能用于控制面不可达时的冷启动兜底，
     * 禁止参与服务端版本比较、禁止作为 DELTA 基线。</p>
     */
    public enum Source {
        /** 在线连接从服务端收到的快照（推送或快照拉取）。 */
        SERVER,
        /** 冷启动时从本地磁盘缓存加载的快照（陈旧视图）。 */
        DISK
    }

    /** 服务视图 proto，不可变。 */
    private final ServiceView view;
    /** 连接内版本二元组 {@code (apRev, cpRev)}。 */
    private final ViewVersion version;
    /** 服务端计算的视图摘要，用于排障与日志关联；可能为空串，不做本地强校验。 */
    private final String viewDigest;
    /** 视图来源：在线服务端或本地磁盘。 */
    private final Source source;
    /** 视图写入/生成时间（毫秒）；在线快照为 0，磁盘缓存为文件记录的 wroteAtMs。 */
    private final long wroteAtMs;

    /**
     * 构造不可变视图快照。
     *
     * @param view       服务视图，不能为空
     * @param version    版本二元组，不能为空
     * @param viewDigest 视图摘要，null 归一化为空串
     */
    public ServiceViewSnapshot(ServiceView view, ViewVersion version, String viewDigest) {
        this(view, version, viewDigest, Source.SERVER, 0L);
    }

    /**
     * 完整构造：显式指定视图来源与写入时间。
     *
     * <p>仅磁盘缓存加载路径应传入 {@link Source#DISK}；在线推送与快照拉取必须使用
     * {@link Source#SERVER}。{@code DISK} 来源的快照会被标记为 stale。</p>
     *
     * @param view       服务视图，不能为空
     * @param version    版本二元组，不能为空（stale 快照仅保留展示，不参与版本比较）
     * @param viewDigest 视图摘要，null 归一化为空串
     * @param source     视图来源，不能为空
     * @param wroteAtMs  写入/生成时间（毫秒），非负
     */
    public ServiceViewSnapshot(ServiceView view, ViewVersion version, String viewDigest, Source source, long wroteAtMs) {
        this.view = Objects.requireNonNull(view, "view");
        this.version = Objects.requireNonNull(version, "version");
        this.viewDigest = viewDigest == null ? "" : viewDigest;
        this.source = Objects.requireNonNull(source, "source");
        if (wroteAtMs < 0L) {
            throw new IllegalArgumentException("wroteAtMs must not be negative");
        }
        this.wroteAtMs = wroteAtMs;
    }

    /**
     * 便捷工厂：按分量版本构造快照。
     *
     * @param view       服务视图，不能为空
     * @param apRev      AP 侧版本，非负
     * @param cpRev      CP 侧版本，非负
     * @param viewDigest 视图摘要
     * @return 视图快照
     */
    public static ServiceViewSnapshot of(ServiceView view, long apRev, long cpRev, String viewDigest) {
        return new ServiceViewSnapshot(view, new ViewVersion(apRev, cpRev), viewDigest);
    }

    /**
     * 构造本地磁盘缓存加载的陈旧视图快照。
     *
     * <p><b>安全红线：</b>stale 视图只用于控制面完全不可达时的冷启动兜底，禁止参与服务端版本比较，
     * 禁止作为 DELTA 基线；在线收到任意快照后必须整体替换为非 stale 视图。</p>
     *
     * @param view       服务视图，不能为空
     * @param version    磁盘记录的版本二元组（仅作展示与排障，不参与在线比较）
     * @param viewDigest 视图摘要
     * @param wroteAtMs  磁盘缓存写入时间（毫秒），非负
     * @return 标记为 stale 的磁盘快照
     */
    public static ServiceViewSnapshot staleFromDisk(ServiceView view, ViewVersion version, String viewDigest,
                                                    long wroteAtMs) {
        return new ServiceViewSnapshot(view, version, viewDigest, Source.DISK, wroteAtMs);
    }

    /** @return 服务视图 proto */
    public ServiceView view() {
        return view;
    }

    /** @return 版本二元组 */
    public ViewVersion version() {
        return version;
    }

    /** @return AP 侧版本分量 */
    public long apRev() {
        return version.apRev();
    }

    /** @return CP 侧版本分量 */
    public long cpRev() {
        return version.cpRev();
    }

    /** @return 服务端视图摘要（可能为空串） */
    public String viewDigest() {
        return viewDigest;
    }

    /** @return 视图来源（在线服务端或本地磁盘缓存） */
    public Source source() {
        return source;
    }

    /** @return 是否为本地磁盘缓存加载的陈旧视图（{@code source == DISK}） */
    public boolean isStale() {
        return source == Source.DISK;
    }

    /** @return 视图写入/生成时间（毫秒）；在线快照返回 0 */
    public long wroteAtMs() {
        return wroteAtMs;
    }

    /** @return 视图所属服务键 */
    public ServiceKey serviceKey() {
        return view.getServiceKey();
    }

    /** @return 视图内实例列表（proto 返回不可变列表） */
    public List<InstanceView> instances() {
        return view.getInstancesList();
    }

    /**
     * 判断当前快照是否比另一个快照更新。
     *
     * <p>连接内版本比较采用字典序：先比较 {@code apRev}，相等再比较 {@code cpRev}；
     * 与推送发送端 {@code PushStreamSession.isNewer} 的口径一致。</p>
     *
     * @param other 待比较的旧快照，不能为空
     * @return 当前版本严格更大时返回 true
     */
    public boolean isNewerThan(ServiceViewSnapshot other) {
        Objects.requireNonNull(other, "other");
        // 安全红线：stale 视图不参与服务端版本比较，避免业务误用磁盘版本做新旧判断或 DELTA 基线。
        if (isStale() || other.isStale()) {
            throw new IllegalStateException("stale snapshot must not participate in version comparison");
        }
        return version.compareTo(other.version) > 0;
    }

    @Override
    public String toString() {
        return "ServiceViewSnapshot{service=" + view.getServiceKey().getNamespace() + "/"
                + view.getServiceKey().getServiceName() + "/" + view.getServiceKey().getCluster()
                + ", version=" + version + ", instances=" + view.getInstancesCount()
                + ", source=" + source + ", stale=" + isStale() + "}";
    }
}
