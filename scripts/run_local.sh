#!/usr/bin/env bash
# 本机演练启动器：拉起 3 个出口 UDP 采集器（9101/9102/9103）+ FastAPI（8000）。
# 用法：bash scripts/run_local.sh
# 停止：Ctrl-C（会同时带走采集器）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PYTHON:-python3}"
TOKEN="${PROBE_INTERNAL_TOKEN:-local-drill-token}"
export PROBE_INTERNAL_TOKEN="$TOKEN"
export ECMP_STATE_FILE="$ROOT/data/state.json"
export EGRESS_TARGETS='{"P1":"127.0.0.1:9101","P2":"127.0.0.1:9102","P3":"127.0.0.1:9103"}'

# 合批上报参数（与 docker-compose.yml / .env.example 同名、同默认值；
# 可用环境变量覆盖，例如 BATCH_MAX_SIZE=4 BATCH_MAX_WAIT_SECONDS=0.3 bash scripts/run_local.sh）
export BATCH_MAX_SIZE="${BATCH_MAX_SIZE:-8}"
export BATCH_MAX_WAIT_SECONDS="${BATCH_MAX_WAIT_SECONDS:-0.5}"
export PENDING_MAX="${PENDING_MAX:-256}"
export BATCH_MAX_INFLIGHT="${BATCH_MAX_INFLIGHT:-2}"
export BATCH_HTTP_TIMEOUT="${BATCH_HTTP_TIMEOUT:-2.0}"
export BATCH_RETRY_DELAY_SECONDS="${BATCH_RETRY_DELAY_SECONDS:-0.3}"

mkdir -p data logs/egress artifacts

# 依赖自检（Docker 环境不需要本脚本；本机缺依赖时尝试用户级安装）
if ! "$PY" -c "import fastapi, uvicorn, pydantic" >/dev/null 2>&1; then
  echo "[run_local] 缺少 FastAPI 依赖，尝试安装 requirements.txt ..."
  "$PY" -m pip install --user --break-system-packages -r "$ROOT/requirements.txt"
fi

PIDS=()
start_collector() {
  local port_id="$1" listen_port="$2"
  "$PY" "$ROOT/services/egress_collector.py" \
    --port-id "$port_id" \
    --listen-port "$listen_port" \
    --callback-url "http://127.0.0.1:8000" \
    --token "$TOKEN" \
    --log-dir "$ROOT/logs/egress" \
    >"$ROOT/logs/egress/collector-${port_id}.log" 2>&1 &
  PIDS+=("$!")
  echo "[run_local] 采集器 ${port_id} 监听 UDP ${listen_port} (pid $!)"
}

start_collector P1 9101
start_collector P2 9102
start_collector P3 9103

cleanup() {
  echo "[run_local] 停止全部子进程 ..."
  kill "${PIDS[@]}" 2>/dev/null || true
  kill "${APP_PID:-}" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

# 给采集器一点绑定时间
sleep 0.5

echo "[run_local] 启动 FastAPI: http://127.0.0.1:8000  (文档 /docs, 演练台 /)"
"$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
  >"$ROOT/logs/uvicorn.log" 2>&1 &
APP_PID=$!
PIDS+=("$APP_PID")

# 等待健康检查
for i in $(seq 1 40); do
  if "$PY" -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=1).status==200 else 1)" 2>/dev/null; then
    echo "[run_local] 健康检查通过。"
    break
  fi
  if ! kill -0 "$APP_PID" 2>/dev/null; then
    echo "[run_local] FastAPI 启动失败，见 logs/uvicorn.log" >&2
    tail -30 "$ROOT/logs/uvicorn.log" >&2 || true
    exit 1
  fi
  sleep 0.5
done

echo
echo "================================================================"
echo " 演练台 UI : http://127.0.0.1:8000/"
echo " Swagger   : http://127.0.0.1:8000/docs"
echo " 探测核对  : python3 scripts/run_demo.py"
echo " 采集器日志: $ROOT/logs/egress/collector-P*.log"
echo " 按 Ctrl-C 停止"
echo "================================================================"
echo

wait "$APP_PID"
