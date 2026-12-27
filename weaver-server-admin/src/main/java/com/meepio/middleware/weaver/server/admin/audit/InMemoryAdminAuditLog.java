package com.meepio.middleware.weaver.server.admin.audit;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

/**
 * 有界内存审计日志：环形保留最近 {@code maxEntries} 条记录。
 *
 * <p>并发模型：所有读写由实例锁保护；仅在内存做常数时间追加与 O(limit) 查询，
 * 不执行磁盘 IO，避免审计写放大拖慢管理请求线程。容量满时淘汰最旧记录。</p>
 *
 * <p>注意：内存审计在进程重启后丢失，属于首版可接受约束；生产持久化审计由后续存储实现替换。</p>
 */
public final class InMemoryAdminAuditLog implements AdminAuditLog {
    /** 最大保留条数。 */
    private final int maxEntries;
    /** 环形存储（队首最旧，队尾最新）。 */
    private final Deque<AdminAuditRecord> records = new ArrayDeque<AdminAuditRecord>();

    /**
     * 构造有界审计日志。
     *
     * @param maxEntries 最大保留条数，必须为正
     */
    public InMemoryAdminAuditLog(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.maxEntries = maxEntries;
    }

    @Override
    public synchronized void append(AdminAuditRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("record must not be null");
        }
        // 容量已满时先淘汰最旧记录，保证内存上限严格可控。
        while (records.size() >= maxEntries) {
            records.pollFirst();
        }
        records.addLast(record);
    }

    @Override
    public synchronized List<AdminAuditRecord> latest(int limit) {
        if (limit <= 0) {
            return Collections.emptyList();
        }
        List<AdminAuditRecord> result = new ArrayList<AdminAuditRecord>(Math.min(limit, records.size()));
        // 倒序遍历（最新在前），达到 limit 即停止，避免复制全部历史。
        java.util.Iterator<AdminAuditRecord> descending = records.descendingIterator();
        while (descending.hasNext() && result.size() < limit) {
            result.add(descending.next());
        }
        return Collections.unmodifiableList(result);
    }

    /** @return 当前保存的审计记录条数 */
    public synchronized int size() {
        return records.size();
    }

    /** @return 最大保留条数 */
    public int maxEntries() {
        return maxEntries;
    }
}

