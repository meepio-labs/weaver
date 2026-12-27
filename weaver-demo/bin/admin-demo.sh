#!/usr/bin/env bash
# 管理 HTTP API 演示脚本（需要先执行 run-server.sh 启动服务端）。
# 可用环境变量覆盖地址与令牌：WEAVER_ADMIN_URL / WEAVER_VIEWER_TOKEN / WEAVER_OPS_TOKEN / WEAVER_ADMIN_TOKEN。
set -euo pipefail

BASE_URL="${WEAVER_ADMIN_URL:-http://127.0.0.1:9091/weaver/admin/v1}"
VIEWER_TOKEN="${WEAVER_VIEWER_TOKEN:-demo-viewer-token}"
OPS_TOKEN="${WEAVER_OPS_TOKEN:-demo-ops-token}"
ADMIN_TOKEN="${WEAVER_ADMIN_TOKEN:-demo-admin-token}"

show() {
  local title="$1"
  shift
  echo
  echo "### $title"
  echo "$ $*"
  "$@"
  echo
}

show "健康检查（免鉴权）" curl -sS "$BASE_URL/healthz"
show "就绪检查（免鉴权）" curl -sS "$BASE_URL/readyz"
show "服务目录（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/services?namespace=default"
show "实例列表（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/services/default/demo-orders/default/instances"
show "会话列表（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/sessions?pageSize=10"
show "指标快照（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" "$BASE_URL/metrics"
show "Prometheus 文本指标（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/metrics/prometheus"
show "CP 写入服务级探测策略（OPERATOR）" curl -sS -X POST \
  -H "Authorization: Bearer $OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"operation":"PUT_PROBE_POLICY","payload":{"namespace":"default","serviceName":"demo-orders","enabled":true,"probeType":"http","path":"/healthz","intervalMs":5000,"timeoutMs":1000,"failureThreshold":3,"successThreshold":2},"reason":"demo: 更新演示服务探测策略"}' \
  "$BASE_URL/cp/write"
show "CP 读取服务级探测策略（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/cp/read?query=probe/default/demo-orders"
show "审计记录（VIEWER）" curl -sS -H "Authorization: Bearer $VIEWER_TOKEN" \
  "$BASE_URL/audit?limit=5"
echo "提示：ADMIN 令牌（$ADMIN_TOKEN）可用于 ACL/配额/命名空间等高危操作；curl 示例见 weaver-demo/http/admin-demo.http"
echo "浏览器管理控制台：http://127.0.0.1:9091/ （或 http://127.0.0.1:9091/weaver/admin/console）"
