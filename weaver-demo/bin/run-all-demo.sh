#!/usr/bin/env bash
# 一键演示：顺序预构建 → 后台启动服务端 → 等待 readyz → 后台启动 Provider → 前台运行 Consumer → 清理进程。
# 使用前请确保 9090（gRPC）、9091（管理 HTTP）、19092（单节点 CP Raft）端口未被占用。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

LOG_DIR="$WEAVER_DEMO_DIR/work/logs"
mkdir -p "$LOG_DIR"

echo "[run-all-demo] 预构建服务端与 Demo 模块（离线 Maven）..."
ensure_classpath weaver-server >/dev/null
ensure_classpath weaver-demo >/dev/null
export WEAVER_DEMO_SKIP_BUILD=1

SERVER_PID=""
PROVIDER_PID=""
cleanup() {
  if [[ -n "$PROVIDER_PID" ]] && kill -0 "$PROVIDER_PID" 2>/dev/null; then
    kill "$PROVIDER_PID" 2>/dev/null || true
    wait "$PROVIDER_PID" 2>/dev/null || true
  fi
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

ADMIN_BASE="http://127.0.0.1:9091/weaver/admin/v1"
echo "[run-all-demo] 启动服务端，日志：$LOG_DIR/server.log"
"$SCRIPT_DIR/run-server.sh" >"$LOG_DIR/server.log" 2>&1 &
SERVER_PID=$!

ready=0
for _ in $(seq 1 60); do
  if curl -fsS "$ADMIN_BASE/readyz" >/dev/null 2>&1; then
    ready=1
    break
  fi
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "[run-all-demo] 服务端提前退出，日志末尾："
    tail -n 60 "$LOG_DIR/server.log" || true
    exit 1
  fi
  sleep 1
done
if [[ "$ready" != "1" ]]; then
  echo "[run-all-demo] 服务端 60 秒内未就绪，日志末尾："
  tail -n 60 "$LOG_DIR/server.log" || true
  exit 1
fi

echo "[run-all-demo] 启动 Provider（后台），日志：$LOG_DIR/provider.log"
"$SCRIPT_DIR/run-provider.sh" --duration-seconds 30 >"$LOG_DIR/provider.log" 2>&1 &
PROVIDER_PID=$!

registered=0
for _ in $(seq 1 20); do
  if curl -fsS -H "Authorization: Bearer demo-viewer-token" \
      "$ADMIN_BASE/services?namespace=default" 2>/dev/null | grep -q "demo-orders"; then
    registered=1
    break
  fi
  if ! kill -0 "$PROVIDER_PID" 2>/dev/null; then
    echo "[run-all-demo] Provider 提前退出，日志末尾："
    tail -n 40 "$LOG_DIR/provider.log" || true
    exit 1
  fi
  sleep 1
done
if [[ "$registered" != "1" ]]; then
  echo "[run-all-demo] 等待实例注册超时，Provider 日志末尾："
  tail -n 40 "$LOG_DIR/provider.log" || true
  exit 1
fi

echo "[run-all-demo] 运行 Consumer 示例（约 8 秒）..."
"$SCRIPT_DIR/run-consumer.sh" --duration-seconds 8
echo "[run-all-demo] 演示完成；可执行 $SCRIPT_DIR/admin-demo.sh 查看管理 API 示例（服务端已停止，需先手动启动）"
