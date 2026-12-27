/**
 * 集群总览只读端口与视图。
 *
 * <p>本包只暴露成员状态（SWIM）、AP epoch 与 Raft 概览等只读投影，不向管理面暴露任何可写入口。
 * 管理面不直接修改成员状态、不触发成员驱逐，所有集群控制动作由数据面自身协议负责。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin.cluster;
