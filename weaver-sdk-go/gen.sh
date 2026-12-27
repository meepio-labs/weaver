#!/usr/bin/env bash
# 重新生成 Go protobuf / gRPC 代码。
# 依赖：protoc、protoc-gen-go、protoc-gen-go-grpc（需在 PATH 中）。
# 用法：在 weaver-sdk-go 目录执行 bash gen.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PROTO_DIR="$REPO_ROOT/weaver-proto/src/main/proto"
MODULE="github.com/meepio-labs/weaver/weaver-sdk-go"

export PATH="$PATH:$(go env GOPATH)/bin"

cd "$SCRIPT_DIR"
protoc -I "$PROTO_DIR" \
  --go_out=. --go_opt=module="$MODULE" \
  --go-grpc_out=. --go-grpc_opt=module="$MODULE" \
  service_discovery.proto
echo "generated Go stubs under $SCRIPT_DIR/gen/weaver/v1"
