package com.meepio.middleware.weaver.foundation.collection;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * 不可变持久化 AVL 映射（path-copying），put/remove 均为 O(log n)。
 *
 * <p>用途：AP 服务分片发布快照时，需要 O(1) 拿到一个不可变引用，而不能在分片线程里
 * 复制整张实例表（设计 §13.2 / §20.2：快照捕获必须是 O(1) COW 引用，禁止阻塞分片线程）。
 * 每次写入只复制从根到修改点的路径节点，旧版本树保持完全不可变，可被并发读取和快照共享。</p>
 *
 * <p>并发：实例内部字段均为 final，构造完成后即不可变，可安全被多线程读取；
 * 更新由调用方（{@code ServiceApState} 的 synchronized 方法）串行执行后替换引用。</p>
 *
 * <p>约束：key 不允许为 null；value 不允许为 null（需要表达“不存在”时直接 remove）。</p>
 */
public final class PersistentMap<K, V> {
    /** AVL 树根节点；空映射为 null。 */
    private final Node<K, V> root;
    /** 当前映射条目数，构造时随 put/remove 计算，读取为 O(1)。 */
    private final int size;
    /** key 比较器，决定树序；所有派生版本必须沿用同一比较器，否则平衡与查找语义被破坏。 */
    private final Comparator<? super K> comparator;

    private PersistentMap(Node<K, V> root, int size, Comparator<? super K> comparator) {
        this.root = root;
        this.size = size;
        this.comparator = comparator;
    }

    @SuppressWarnings("unchecked")
    /**
     * 创建以 key 自然序比较的空映射。
     *
     * @param <K> key 类型，需实现 {@link Comparable}
     * @param <V> value 类型
     * @return 空映射
     */
    public static <K extends Comparable<? super K>, V> PersistentMap<K, V> empty() {
        // 借用自然序比较器；unchecked 转换仅因泛型擦除，运行时 key 必须可比较。
        return new PersistentMap<K, V>(null, 0, (Comparator<? super K>) Comparator.naturalOrder());
    }

    /**
     * 创建以指定比较器比较的空映射。
     *
     * @param comparator key 比较器，不能为空
     * @return 空映射
     */
    public static <K, V> PersistentMap<K, V> empty(Comparator<? super K> comparator) {
        return new PersistentMap<K, V>(null, 0, Objects.requireNonNull(comparator, "comparator"));
    }

    /**
     * 查找 key 对应 value。
     *
     * @param key 查找 key，不能为空
     * @return 对应 value；不存在返回 null
     */
    public V get(K key) {
        Objects.requireNonNull(key, "key");
        // 二叉搜索：按比较器决定进入左/右子树。
        Node<K, V> current = root;
        while (current != null) {
            int cmp = comparator.compare(key, current.key);
            if (cmp == 0) {
                return current.value;
            }
            current = cmp < 0 ? current.left : current.right;
        }
        return null;
    }

    /**
     * 判断 key 是否存在。显式遍历查找，不依赖 value 是否为空。
     *
     * @param key 查找 key，不能为空
     * @return 存在返回 true
     */
    public boolean containsKey(K key) {
        Objects.requireNonNull(key, "key");
        Node<K, V> current = root;
        while (current != null) {
            int cmp = comparator.compare(key, current.key);
            if (cmp == 0) {
                return true;
            }
            current = cmp < 0 ? current.left : current.right;
        }
        return false;
    }

    /** @return 条目数 */
    public int size() {
        return size;
    }

    /** @return 是否为空映射 */
    public boolean isEmpty() {
        return size == 0;
    }

    /**
     * 返回写入 key/value 后的新映射（旧实例保持不变）。
     *
     * <p>流程：递归 path-copy 插入或替换节点 -> 沿回溯路径 AVL 再平衡 -> 返回新根与 size。
     * 若 key 已存在则 size 不变，否则 +1。</p>
     *
     * @param key   写入 key，不能为空
     * @param value 写入 value，不能为空
     * @return 新映射，可能 size 增加 1
     */
    public PersistentMap<K, V> put(K key, V value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        // 用单元素数组作为递归中“是否新增了 key”的 out 参数，避免装箱。
        boolean[] added = new boolean[1];
        Node<K, V> newRoot = putNode(root, key, value, added);
        return new PersistentMap<K, V>(newRoot, size + (added[0] ? 1 : 0), comparator);
    }

    /**
     * 返回删除 key 后的新映射（旧实例保持不变）。
     *
     * @param key 待删除 key，不能为空
     * @return 删除后的新映射；key 不存在时直接返回当前实例
     */
    public PersistentMap<K, V> remove(K key) {
        Objects.requireNonNull(key, "key");
        // 先探测存在性：不存在时无需新建任何节点，直接复用当前不可变实例。
        if (!containsKey(key)) {
            return this;
        }
        return new PersistentMap<K, V>(removeNode(root, key), size - 1, comparator);
    }

    /**
     * 返回按中序（key 升序）排列的全部条目快照列表（不可变）。
     *
     * @return 不可变条目列表
     */
    public List<Map.Entry<K, V>> entries() {
        List<Map.Entry<K, V>> result = new ArrayList<Map.Entry<K, V>>(size);
        collect(root, result);
        return Collections.unmodifiableList(result);
    }

    /**
     * 返回按 key 升序排列的 key 列表（不可变）。
     *
     * @return 不可变 key 列表
     */
    public List<K> keys() {
        List<K> result = new ArrayList<K>(size);
        collectKeys(root, result);
        return Collections.unmodifiableList(result);
    }

    /**
     * 返回按 key 升序排列的 value 列表（不可变）。
     *
     * @return 不可变 value 列表
     */
    public List<V> values() {
        List<V> result = new ArrayList<V>(size);
        collectValues(root, result);
        return Collections.unmodifiableList(result);
    }

    /**
     * 返回按比较器排序的不可变 key 集合。
     *
     * @return 不可变 TreeSet
     */
    public Set<K> keySet() {
        // 使用与映射一致的比较器，保证集合排序语义与映射查找一致。
        TreeSet<K> set = new TreeSet<K>(comparator);
        set.addAll(keys());
        return Collections.unmodifiableSet(set);
    }

    // ---------- 私有遍历辅助：中序遍历保证输出与比较器顺序一致 ----------

    private void collect(Node<K, V> node, List<Map.Entry<K, V>> out) {
        if (node == null) {
            return;
        }
        collect(node.left, out);
        out.add(new AbstractMap.SimpleImmutableEntry<K, V>(node.key, node.value));
        collect(node.right, out);
    }

    private void collectKeys(Node<K, V> node, List<K> out) {
        if (node == null) {
            return;
        }
        collectKeys(node.left, out);
        out.add(node.key);
        collectKeys(node.right, out);
    }

    private void collectValues(Node<K, V> node, List<V> out) {
        if (node == null) {
            return;
        }
        collectValues(node.left, out);
        out.add(node.value);
        collectValues(node.right, out);
    }

    /**
     * 不可变插入辅助：只在搜索路径上复制节点，回溯时做 AVL 单/双旋转。
     *
     * @param node  当前子树根（可能为 null）
     * @param key   插入 key
     * @param value 插入 value
     * @param added 传出参数：added[0] 置 true 表示新增了 key
     * @return 新子树根
     */
    private Node<K, V> putNode(Node<K, V> node, K key, V value, boolean[] added) {
        if (node == null) {
            // 到达空位：新增叶子节点。
            added[0] = true;
            return new Node<K, V>(key, value, null, null);
        }
        int cmp = comparator.compare(key, node.key);
        if (cmp == 0) {
            // key 已存在：只替换 value，复用左右子树，size 不增加。
            return new Node<K, V>(key, value, node.left, node.right);
        }
        if (cmp < 0) {
            // 递归插入左子树，并复制当前节点 + 再平衡。
            return rebalance(new Node<K, V>(node.key, node.value, putNode(node.left, key, value, added), node.right));
        }
        // 递归插入右子树，并复制当前节点 + 再平衡。
        return rebalance(new Node<K, V>(node.key, node.value, node.left, putNode(node.right, key, value, added)));
    }

    /**
     * 不可变删除辅助：path-copy 删除目标节点；有两个孩子时用中序后继替换。
     *
     * @param node 当前子树根
     * @param key  待删除 key
     * @return 新子树根
     */
    private Node<K, V> removeNode(Node<K, V> node, K key) {
        if (node == null) {
            return null;
        }
        int cmp = comparator.compare(key, node.key);
        if (cmp < 0) {
            return rebalance(new Node<K, V>(node.key, node.value, removeNode(node.left, key), node.right));
        }
        if (cmp > 0) {
            return rebalance(new Node<K, V>(node.key, node.value, node.left, removeNode(node.right, key)));
        }
        if (node.left == null) {
            // 无左孩子：右子树直接顶替，少复制一个节点。
            return node.right;
        }
        if (node.right == null) {
            return node.left;
        }
        // 左右孩子都存在：取右子树最小节点（中序后继）作为新根，避免破坏 BST 性质。
        Node<K, V> successor = minNode(node.right);
        return rebalance(new Node<K, V>(successor.key, successor.value, node.left, removeMin(node.right)));
    }

    /** @return 子树中最左（最小）节点 */
    private Node<K, V> minNode(Node<K, V> node) {
        Node<K, V> current = node;
        while (current.left != null) {
            current = current.left;
        }
        return current;
    }

    /** 删除子树中的最小节点（path-copy），供中序后继替换使用。 */
    private Node<K, V> removeMin(Node<K, V> node) {
        if (node.left == null) {
            return node.right;
        }
        return rebalance(new Node<K, V>(node.key, node.value, removeMin(node.left), node.right));
    }

    /**
     * AVL 再平衡：根据左右高度差做单旋或双旋，旋转同样创建新节点而非原地修改。
     *
     * @param node 待平衡子树根
     * @return 平衡后的新子树根
     */
    private Node<K, V> rebalance(Node<K, V> node) {
        int balance = height(node.left) - height(node.right);
        if (balance > 1) {
            // 左偏：若左子树右偏更重则先左旋左孩子（LR 型双旋）。
            if (height(node.left.left) < height(node.left.right)) {
                node = new Node<K, V>(node.key, node.value, rotateLeft(node.left), node.right);
            }
            return rotateRight(node);
        }
        if (balance < -1) {
            // 右偏：若右子树左偏更重则先右旋右孩子（RL 型双旋）。
            if (height(node.right.right) < height(node.right.left)) {
                node = new Node<K, V>(node.key, node.value, node.left, rotateRight(node.right));
            }
            return rotateLeft(node);
        }
        return node;
    }

    /** 左旋：pivot 为原右孩子，原节点成为其左孩子；返回新子树根。 */
    private Node<K, V> rotateLeft(Node<K, V> node) {
        Node<K, V> pivot = node.right;
        Node<K, V> newLeft = new Node<K, V>(node.key, node.value, node.left, pivot.left);
        return new Node<K, V>(pivot.key, pivot.value, newLeft, pivot.right);
    }

    /** 右旋：pivot 为原左孩子，原节点成为其右孩子；返回新子树根。 */
    private Node<K, V> rotateRight(Node<K, V> node) {
        Node<K, V> pivot = node.left;
        Node<K, V> newRight = new Node<K, V>(node.key, node.value, pivot.right, node.right);
        return new Node<K, V>(pivot.key, pivot.value, pivot.left, newRight);
    }

    /** @return 节点高度；null 视为 0 */
    private int height(Node<K, V> node) {
        return node == null ? 0 : node.height;
    }

    /** 不可变 AVL 节点：所有字段 final，构造时依据左右孩子高度计算自身高度。 */
    private static final class Node<K, V> {
        /** 节点 key */
        final K key;
        /** 节点 value */
        final V value;
        /** 左子树（更小 key） */
        final Node<K, V> left;
        /** 右子树（更大 key） */
        final Node<K, V> right;
        /** 节点高度（叶子为 1），用于平衡因子计算 */
        final int height;

        Node(K key, V value, Node<K, V> left, Node<K, V> right) {
            this.key = key;
            this.value = value;
            this.left = left;
            this.right = right;
            // 高度在构造时一次算好，避免每次旋转/平衡重复递归。
            this.height = Math.max(left == null ? 0 : left.height, right == null ? 0 : right.height) + 1;
        }
    }
}
