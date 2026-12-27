package com.meepio.middleware.weaver.server.probe;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 探测节点指派算法：基于 Rendezvous Hashing（最高随机权重 HRW）为「服务 + 实例」选择负责探测节点。
 *
 * <p>算法特性：</p>
 * <ul>
 *   <li>每个节点独立计算且结果一致：无需中心调度、无需为每个实例产生 CP 写；</li>
 *   <li>节点加入/退出时只有少数实例负责人变化，天然支持接管；</li>
 *   <li>哈希使用 FNV-1a 64 位遍历 {@code nodeId + '\0' + serviceKey + '\0' + host:port} 的 UTF-8 字节，
 *       无平台相关性；分数相同（极低概率）时按 nodeId 字典序更小者胜出，保证确定性。</li>
 * </ul>
 *
 * <p>线程安全：纯函数工具类。</p>
 *
 * @since 0.1.0
 */
public final class RendezvousHash {
    /** FNV-1a 64 位初始偏移量。 */
    private static final long FNV_OFFSET_BASIS = 0xcbf29ce484222325L;
    /** FNV-1a 64 位质数。 */
    private static final long FNV_PRIME = 0x100000001b3L;

    /** 工具类，禁止实例化。 */
    private RendezvousHash() {
    }

    /**
     * 从候选 ALIVE 节点中选择负责目标实例的探测节点。
     *
     * @param key        目标实例键，不能为空
     * @param aliveNodes 候选 ALIVE 节点列表，可为空/含 null；空列表返回 null
     * @return 选中的节点 ID；无可用节点时返回 null
     */
    public static String select(InstanceKey key, List<String> aliveNodes) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (aliveNodes == null || aliveNodes.isEmpty()) {
            return null;
        }
        String bestNode = null;
        long bestScore = 0L;
        for (String node : aliveNodes) {
            if (node == null || node.isEmpty()) {
                continue;
            }
            long score = score(node, key);
            if (bestNode == null) {
                bestNode = node;
                bestScore = score;
                continue;
            }
            int cmp = Long.compareUnsigned(score, bestScore);
            if (cmp > 0 || (cmp == 0 && node.compareTo(bestNode) < 0)) {
                bestNode = node;
                bestScore = score;
            }
        }
        return bestNode;
    }

    /**
     * 计算节点对目标实例的 HRW 得分。
     *
     * @param nodeId 节点 ID
     * @param key    实例键
     * @return 64 位无符号比较得分
     */
    public static long score(String nodeId, InstanceKey key) {
        ServiceKey service = key.serviceKey();
        String material = nodeId + "\u0000" + service.namespace() + "/" + service.serviceName() + "/"
                + service.cluster() + "\u0000" + key.host() + ":" + key.port();
        return fnv1a64(material.getBytes(StandardCharsets.UTF_8));
    }

    /** 对字节序列计算 FNV-1a 64 位哈希。 */
    private static long fnv1a64(byte[] bytes) {
        long hash = FNV_OFFSET_BASIS;
        for (byte value : bytes) {
            hash ^= (value & 0xffL);
            hash *= FNV_PRIME;
        }
        return hash;
    }
}
