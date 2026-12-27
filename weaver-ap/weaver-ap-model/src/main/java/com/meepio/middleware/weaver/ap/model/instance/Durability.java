package com.meepio.middleware.weaver.ap.model.instance;

/**
 * 实例持久化属性。
 */
public enum Durability {
    /** 临时实例：归属客户端会话，走 AP 链路，会话断开/过期后自动删除并生成墓碑。 */
    EPHEMERAL,
    /** 持久实例：归属 CP 权威元数据，走 Raft，不随会话消失。 */
    PERSISTENT
}
