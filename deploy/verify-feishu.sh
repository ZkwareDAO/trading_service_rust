#!/usr/bin/env bash
# 飞书 4 档部署后一步验证：逐档发送一条样例文本并检查响应 code==0。
# 仅输出「档位 + 时间 + HTTP 状态 + code」，绝不打印 URL / 响应体原文。
# URL 来源（优先级）：
#   1) 环境变量 FEISHU_WEBHOOK_BALANCE|ORDER|RISK|POSITION
#   2) 本地不入库文件（默认 <项目根>/飞书机器人信息.txt，每行「档位名 URL」，
#      可用 FEISHU_ENV_FILE 覆盖）——仅主仓/服务器本地存在，严禁入库。
# 用法：bash deploy/verify-feishu.sh
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="${FEISHU_ENV_FILE:-$PROJECT_DIR/飞书机器人信息.txt}"
TIMEOUT="${FEISHU_VERIFY_TIMEOUT:-10}"

if ! command -v curl >/dev/null 2>&1; then
  echo "错误：需要 curl 才能验证飞书 webhook。" >&2
  exit 1
fi

BODY_FILE="$(mktemp)"
trap 'rm -f "$BODY_FILE"' EXIT

configured=0
ok=0
fail=0

for tier in BALANCE ORDER RISK POSITION; do
  var="FEISHU_WEBHOOK_${tier}"
  url="${!var:-}"
  if [ -z "$url" ] && [ -f "$ENV_FILE" ]; then
    case "$tier" in
      BALANCE) key="余额" ;;
      ORDER) key="订单" ;;
      RISK) key="风控" ;;
      POSITION) key="播报" ;;
    esac
    url=$(grep -m1 -E "^[^#]*${key}" "$ENV_FILE" | awk '{print $NF}' || true)
  fi
  if [ -z "$url" ]; then
    echo "tier=${tier} skipped=未配置"
    continue
  fi
  configured=$((configured + 1))
  ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  payload=$(printf '{"msg_type":"text","content":{"text":"W83 飞书通道验证 tier=%s time=%s"}}' "$tier" "$ts")
  # -s 不发 curl 自身错误文本（避免任何含 URL 的输出）；结果只看 http/code。
  http=$(curl -s -m "$TIMEOUT" -o "$BODY_FILE" -w '%{http_code}' \
    -X POST "$url" -H 'Content-Type: application/json' \
    --data-binary "$payload" 2>/dev/null || echo 000)
  code=$(sed -n 's/.*"code"[[:space:]]*:[[:space:]]*\(-\{0,1\}[0-9][0-9]*\).*/\1/p' "$BODY_FILE" | head -1)
  if [ "$http" = "200" ] && [ "$code" = "0" ]; then
    ok=$((ok + 1))
    echo "tier=${tier} time=${ts} http=${http} code=${code} result=OK"
  else
    fail=$((fail + 1))
    echo "tier=${tier} time=${ts} http=${http} code=${code:-none} result=FAIL"
  fi
done

if [ "$configured" -eq 0 ]; then
  echo "未配置任何飞书 webhook：请在 $ENV_FILE 写入 4 档（不入库）或 export FEISHU_WEBHOOK_* 后重试。"
  exit 2
fi
echo "汇总：configured=${configured}/4 ok=${ok} fail=${fail}"
[ "$fail" -eq 0 ]
