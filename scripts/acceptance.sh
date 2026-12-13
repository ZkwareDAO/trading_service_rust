#!/usr/bin/env bash
# 一步验收：clone 后执行本脚本即完成核心功能验收。
#
# 只跑默认 feature，不依赖 CTP SDK / libclang；三方进程（mock 交易所、
# trading-service、策略进程）全部由测试自行拉起，无需预先部署。
# 与 test-all.sh 的区别：test-all.sh 是全量门禁（含 --all-features 与覆盖率），
# 本脚本是“改完功能后能否合入”的最小验收。
set -euo pipefail

cd "$(dirname "$0")/.."

export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

echo "==> 编译被测二进制（mock 交易所 / trading-service / 策略客户端）"
cargo build -p trading-service --bins

echo "==> L1 接口层"
cargo test -p trading-service --test api -- --test-threads=2

echo "==> L2 双进程黑盒（mock 交易所 + trading-service）"
cargo test -p trading-service --test blackbox -- --test-threads=1

# 三进程连体用例在 P3 落地后自动纳入；未落地时跳过，保证脚本当下可绿。
if [[ -f crates/trading-service/tests/three_party/main.rs ]]; then
  echo "==> L2 三进程连体（mock + trading-service + 策略）"
  cargo test -p trading-service --test three_party -- --test-threads=1
else
  echo "==> 跳过三进程连体：tests/three_party 尚未落地"
fi

echo "==> 验收通过"
