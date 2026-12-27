/**
 * 实例管理查询领域包：业务合并视图、内部调试视图与实例 port（设计 §12.4）。
 *
 * <p>实例写操作一律不允许通过管理面直接修改 AP 状态；受控删除/更新只能走 CP 或数据面协议。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin.instance;
