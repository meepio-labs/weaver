#!/usr/bin/env bash
# 启动单节点 Demo 服务端（含 epoch 持久化、单节点 CP 与管理 HTTP API）。
# 默认监听 gRPC 127.0.0.1:9090、管理 HTTP 127.0.0.1:9091；额外参数会覆盖配置（例如 --port 19090）。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

mkdir -p "$WEAVER_DEMO_DIR/work/node-1" "$WEAVER_DEMO_DIR/work/node-1-cp"
run_module_main weaver-server com.meepio.middleware.weaver.server.WeaverServerMain \
  --config "$WEAVER_DEMO_DIR/config/weaver-server-demo.properties" "$@"
