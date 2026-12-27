/**
 * AP/CP 跨域只读桥接包：集中维护 AP 与 CP 两侧服务键归一化规则（默认集群 {@code default} ↔ 空 cluster）
 * 以及 CP 投影只读查找，不持有状态、不依赖推送或网络实现。
 *
 * <p>独立成模块后，推送、探测、管理适配等使用方统一依赖本包，避免把跨域适配逻辑塞进某一个业务模块。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.ap.bridge;
