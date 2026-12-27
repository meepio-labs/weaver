#!/usr/bin/env bash
# 启动一个临时 Weaver Java Server（临时端口 + 临时数据目录），再运行 Go SDK 真实服务端集成测试。
# 依赖：JDK 8+、Maven、go；在仓库内任意目录执行均可。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SDK_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="$(cd "$SDK_DIR/.." && pwd)"

cd "$REPO_ROOT"
echo "[1/3] building weaver-server classpath..."
mvn -o -q -pl weaver-server -am -DskipTests compile dependency:build-classpath \
  -Dmdep.outputFile=target/runtime-cp.txt
CP="$REPO_ROOT/weaver-server/target/classes:$(cat "$REPO_ROOT/weaver-server/target/runtime-cp.txt")"

PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
TMP_DIR="$(mktemp -d /tmp/weaver-go-it.XXXXXX)"
LOG="$TMP_DIR/server.log"
JAVA_PID=""
cleanup() {
  if [ -n "$JAVA_PID" ]; then
    kill "$JAVA_PID" 2>/dev/null || true
    sleep 1
    kill -9 "$JAVA_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "[2/3] starting temporary Weaver Server on 127.0.0.1:$PORT ..."
java -Dfile.encoding=UTF-8 -cp "$CP" com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id "go-sdk-it-node" --host 127.0.0.1 --port "$PORT" --data-dir "$TMP_DIR/data" \
  >"$LOG" 2>&1 &
JAVA_PID=$!

READY=0
for _ in $(seq 1 40); do
  if grep -q "Weaver discovery node started" "$LOG"; then
    READY=1
    break
  fi
  sleep 0.25
done
if [ "$READY" != "1" ]; then
  echo "server failed to start; log:" >&2
  cat "$LOG" >&2
  exit 1
fi

echo "[3/3] running Go integration test..."
cd "$SDK_DIR"
WEAVER_IT_ENDPOINT="127.0.0.1:$PORT" go test -run TestIntegrationAgainstRealServer -v ./...
