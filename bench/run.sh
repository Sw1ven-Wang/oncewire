#!/usr/bin/env bash
# 固定条件压测：bench/run.sh <标签> [场景…]    场景：hot many slow flood storm
# 环境变量：PROJECT 容器前缀，URL 节点地址，USERS/MEMBERS/RATE/WARM/TIME/REPEAT
# 结果追加到 reports/perf/<标签>.jsonl：客户端数据 + 数据库语句数 + 容器 CPU（占单核百分比）。
set -euo pipefail
cd "$(dirname "$0")/.."; LABEL=$1; shift; [ $# -gt 0 ] || set -- hot many
PROJECT=${PROJECT:-tinode-lab-mod}; URL=${URL:-http://127.0.0.1:6060}
USERS=${USERS:-100} MEMBERS=${MEMBERS:-5} RATE=${RATE:-80} WARM=${WARM:-15} TIME=${TIME:-60} REPEAT=${REPEAT:-3}
export PATH="$HOME/.local/toolchains/go1.26.10/bin:$PATH"
go -C bench build -o "$PWD/.run/bench" .
mkdir -p reports/perf; OUT=reports/perf/$LABEL.jsonl
DB=$(docker ps --format '{{.Names}}' | grep "^$PROJECT-db"); BOXES=$(docker ps --format '{{.Names}}' | grep "^$PROJECT-")
cpu() { docker exec "$1" cat /sys/fs/cgroup/cpu.stat | awk '/^usage_usec/{print $2}'; }
statements() { docker exec "$DB" mysql -uroot -ptinode-local -N -e "show global status like 'Questions'" 2>/dev/null | cut -f2; }
# 断线重连：语句数由压测程序自己统计。BACKOFF=old|new|none
storm() {
  .run/bench -url "$URL" -scenario storm -users "$USERS" -members "$MEMBERS" -backoff "${BACKOFF:-new}" -db "$DB" -label "$LABEL" 2>.run/bench.err | tee -a "$OUT" |
    jq -r '"\(.label) storm 退避 \(.backoff) 断开 \(.dropped) 恢复 P50/95/最大 \(.recovery_ms.P50)/\(.recovery_ms.P95)/\(.recovery_ms.Max) 失败尝试 \(.failed_tries) 未恢复 \(.not_recovered_or_incomplete) 重 \(.repeated) 语句 \(.db_statements) 峰值 \(.db_statements_peak_per_s)/s"'
}
for s in "$@"; do for i in $(seq "$REPEAT"); do
  if [ "$s" = storm ]; then storm; continue; fi
  # slow：3 个连接停止读取，大消息，总量须超过网络缓冲（约 20 MB）才会填满发送队列；flood：一个账号另发 FLOOD 条/秒。
  case $s in slow) extra="-scenario hot -slow 3 -bytes ${SLOW_BYTES:-12000}";; flood) extra="-scenario many -flood ${FLOOD:-100}";; *) extra="-scenario $s";; esac
  .run/bench -url "$URL" $extra -users "$USERS" -members "$MEMBERS" -rate "$RATE" -warm "${WARM}s" -time "${TIME}s" -label "$LABEL" >.run/bench.json 2>.run/bench.err &
  pid=$!; until grep -q 已就绪 .run/bench.err; do kill -0 $pid || { cat .run/bench.err; exit 1; }; sleep .2; done
  sleep "$WARM"; q0=$(statements); declare -A c0; for b in $BOXES; do c0[$b]=$(cpu "$b"); done; t0=$(date +%s%N)
  sleep $((TIME - 2)); q1=$(statements); t1=$(date +%s%N); load='{}'
  for b in $BOXES; do load=$(jq -c --arg b "${b#"$PROJECT"-}" --argjson v "$(( ($(cpu "$b") - c0[$b]) * 100000 / (t1 - t0) ))" '.[$b]=$v' <<<"$load"); done
  wait $pid
  jq -c --argjson cpu "$load" --argjson q "$(( (q1 - q0) * 1000000000 / (t1 - t0) ))" '. + {cpu_percent:$cpu, db_statements_per_s:$q}' .run/bench.json | tee -a "$OUT" |
    jq -r '"\(.label) \(.scenario) 写入 \(.saved_per_s)/s 送达 \(.delivered_per_s)/s 确认 P50/95/99 \(.ack_ms.P50)/\(.ack_ms.P95)/\(.ack_ms.P99) 接收 \(.receive_ms.P50)/\(.receive_ms.P95)/\(.receive_ms.P99) 缺 \(.missing) 重 \(.repeated) 码 \(.codes) 语句 \(.db_statements_per_s)/s CPU \(.cpu_percent) \(.slow // "") \(.flood // "")"'
done; done
