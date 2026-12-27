/**
 * 数据面策略执行：命名空间启停校验与本地近似配额校验（配额来源 CP 投影，计数基于本节点 AP 账本）。
 *
 * <p>ACL 的权威校验在 CP 写路径（Leader 状态机）执行；数据面当前协议（Hello）不携带认证凭据/主体，
 * 因此不基于自报 {@code client_id} 做 ACL 判定，待后续接入 Token/mTLS 认证后在同一策略层扩展。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.grpc.policy;
