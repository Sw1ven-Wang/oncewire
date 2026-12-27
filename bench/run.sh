#!/usr/bin/env bash
# 固定条件压测：bench/run.sh <标签> [场景…]    场景：hot many slow flood storm
# 环境变量：PROJECT 容器前缀，URL 节点地址，USERS/MEMBERS/RATE/WARM/TIME/REPEAT
# 结果追加到 BENCH_DIR/<标签>.jsonl。LEGACY=1 使用旧格式：客户端数据 + 数据库语句数 + 容器 CPU（占单核百分比）。
set -euo pipefail
cd "$(dirname "$0")/.."; LABEL=$1; shift; [ $# -gt 0 ] || set -- hot many
PROJECT=${PROJECT:-tinode-lab-mod}; URL=${URL:-http://127.0.0.1:6060}
USERS=${USERS:-100} MEMBERS=${MEMBERS:-5} RATE=${RATE:-80} WARM=${WARM:-15} TIME=${TIME:-60} REPEAT=${REPEAT:-3}
export PATH="$HOME/.local/toolchains/go1.26.10/bin:$PATH"
[[ $REPEAT =~ ^[1-9][0-9]*$ && $TIME =~ ^[0-9]+$ && $TIME -gt 2 && $WARM =~ ^[0-9]+$ ]] || exit 2
BENCH_DIR=${BENCH_DIR:-.run/bench-results}; mkdir -p "$BENCH_DIR"
work=$(mktemp -d .run/bench.XXXXXXXX)
trap 'rm -rf "$work"' EXIT
go -C bench build -o "$PWD/$work/bench" .
OUT=$BENCH_DIR/$LABEL.jsonl
DB=$(docker ps --filter "label=com.docker.compose.project=$PROJECT" --filter 'label=com.docker.compose.service=db' --format '{{.Names}}')
BOXES=$(docker ps --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Names}}')
test -n "$DB"
args=(-db "$DB" -legacy="${LEGACY:-false}")
build=$(curl -fsS "${URL%%,*}/build-id.txt")
test -n "$build"
if [[ -n ${EXPECTED_BUILD:-} ]]; then test "$build" = "$EXPECTED_BUILD"; fi
append() {
  jq -ce --arg build "$build" 'if (.scenario and .users) then . + {build:$build} else error("无效样本") end' |
    tee -a "$OUT" | jq -ce 'if .row_counts_match == false then error("消息行数与确认数不一致") else . end'
}
cpu() { docker exec "$1" cat /sys/fs/cgroup/cpu.stat | awk '/^usage_usec/{print $2}'; }
statements() { docker exec "$DB" bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N -e "show global status like \"Questions\""' | cut -f2; }
# 断线重连：语句数由压测程序自己统计。BACKOFF=old|new|none
storm() {
  "$work/bench" "${args[@]}" -url "$URL" -scenario storm -users "$USERS" -members "$MEMBERS" -backoff "${BACKOFF:-new}" -label "$LABEL" 2>"$work/bench.err" | append |
    jq -r '"\(.label) storm 退避 \(.backoff) 断开 \(.dropped) 恢复 P50/95/最大 \(.recovery_ms.P50)/\(.recovery_ms.P95)/\(.recovery_ms.Max) 失败尝试 \(.failed_tries) 未恢复 \(.not_recovered_or_incomplete) 重 \(.repeated) 语句 \(.db_statements) 峰值 \(.db_statements_peak_per_s)/s"'
}
for s in "$@"; do for i in $(seq "$REPEAT"); do
  if [ "$s" = storm ]; then storm; continue; fi
  # slow：3 个连接停止读取，大消息，总量须超过网络缓冲（约 20 MB）才会填满发送队列；flood：一个账号另发 FLOOD 条/秒。
  case $s in slow) extra="-scenario hot -slow 3 -bytes ${SLOW_BYTES:-12000}";; flood) extra="-scenario many -flood ${FLOOD:-100}";; *) extra="-scenario $s";; esac
  "$work/bench" "${args[@]}" -url "$URL" $extra -users "$USERS" -members "$MEMBERS" -rate "$RATE" -warm "${WARM}s" -time "${TIME}s" -label "$LABEL" >"$work/bench.json" 2>"$work/bench.err" &
  pid=$!; until grep -q 已就绪 "$work/bench.err"; do kill -0 "$pid" || { echo "压测启动失败" >&2; exit 1; }; sleep .2; done
  sleep "$WARM"; q0=$(statements); declare -A c0; for b in $BOXES; do c0[$b]=$(cpu "$b"); done; t0=$(date +%s%N)
  sleep $((TIME - 2)); q1=$(statements); t1=$(date +%s%N); load='{}'
  for b in $BOXES; do load=$(jq -c --arg b "${b#"$PROJECT"-}" --argjson v "$(( ($(cpu "$b") - c0[$b]) * 100000 / (t1 - t0) ))" '.[$b]=$v' <<<"$load"); done
  wait $pid
  jq -c --argjson cpu "$load" --argjson q "$(( (q1 - q0) * 1000000000 / (t1 - t0) ))" '. + {cpu_percent:$cpu, db_statements_per_s:$q}' "$work/bench.json" | append |
    jq -r '"\(.label) \(.scenario) 确认成功 \(.accepted_per_s)/s 送达 \(.delivered_per_s)/s 确认 P50/95/99 \(.ack_ms.P50)/\(.ack_ms.P95)/\(.ack_ms.P99) 接收 \(.receive_ms.P50)/\(.receive_ms.P95)/\(.receive_ms.P99) 缺 \(.missing) 重 \(.repeated) 码 \(.codes) 语句 \(.db_statements_per_s)/s CPU \(.cpu_percent) \(.slow // "") \(.flood // "")"'
done; done
