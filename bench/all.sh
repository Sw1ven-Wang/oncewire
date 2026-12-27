#!/usr/bin/env bash
# Optional arguments: base mod before cluster. Requires prebuilt images.
# BENCH_PROJECT/BENCH_HTTP_PORT override only the disposable deployment.
set -euo pipefail
cd "$(dirname "$0")/.."
[ $# -gt 0 ] || set -- base mod before cluster
export WARM=${WARM:-10} TIME=${TIME:-30} REPEAT=${REPEAT:-3}
[[ $REPEAT =~ ^[1-9][0-9]*$ ]] || exit 2
mkdir -p .run
BENCH_DIR=$(mktemp -d .run/bench-results.XXXXXXXX); export BENCH_DIR
echo "结果目录 $BENCH_DIR"
unset MSG_RATE CONF INIT_FLAGS
docker info >/dev/null
active=
stop() {
  [ -n "$active" ] || return 0
  scripts/lab.sh "$active" compose down -v >/dev/null
  active=
}
trap stop EXIT
start() {
  local part=$1
  export PROJECT=${BENCH_PROJECT:-im-bench-$$-$part} HTTP_PORT=${BENCH_HTTP_PORT:-6297}
  export URL=http://127.0.0.1:$HTTP_PORT IMAGE=${MOD_IMAGE:-tinode-lab:mod}
  local mode=mod
  case "$part" in
    base) mode=base; IMAGE=${BASE_IMAGE:-tinode-lab:base} ;;
    before) IMAGE=${BEFORE_IMAGE:-tinode-lab:im-47ec8d8} ;;
    cluster)
      mode=cluster
      PROJECT=${BENCH_CLUSTER_PROJECT:-im-bench-$$-cluster}
      HTTP_PORT=${BENCH_CLUSTER_PORT:-6280}
      export PORT0=$((HTTP_PORT+1)) PORT1=$((HTTP_PORT+2)) PORT2=$((HTTP_PORT+3))
      URL=http://127.0.0.1:$PORT0,http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2 ;;
  esac
  case "$PROJECT" in tinode-lab-*|'') echo '禁止操作日常项目'; exit 2;; esac
  case "$HTTP_PORT" in 6060|6065|6070|6080) echo '请使用独立端口'; exit 2;; esac
  local used
  used=$(docker volume ls -q --filter "name=^${PROJECT}_")
  test -z "$used" || { echo '请使用没有数据卷的独立项目'; exit 2; }
  EXPECTED_BUILD=$(docker run --rm --entrypoint cat "$IMAGE" /opt/tinode/static/build-id.txt)
  export EXPECTED_BUILD
  test -n "$EXPECTED_BUILD"
  case "$part" in
    base) test "$EXPECTED_BUILD" = 0.25.5-upstream ;;
    before) [[ $EXPECTED_BUILD = im-47ec8d8* ]] ;;
    *) [[ $EXPECTED_BUILD = im-* && $EXPECTED_BUILD != *-fault ]]
       if [ -n "${MOD_BUILD:-}" ]; then test "$EXPECTED_BUILD" = "$MOD_BUILD"; fi ;;
  esac
  active=$mode
  SKIP_BUILD=1 scripts/lab.sh "$mode" up >/dev/null
  echo "$part $EXPECTED_BUILD"
  local address
  for address in ${URL//,/ }; do test "$(curl -fsS "$address/build-id.txt")" = "$EXPECTED_BUILD"; done
  sleep 5
}
measure() {
  local label=$1 file="$BENCH_DIR/$1.jsonl" n=0
  shift
  if [ -f "$file" ]; then n=$(wc -l <"$file"); fi
  bench/run.sh "$label" "$@"
  test "$(wc -l <"$file")" -eq "$((n + $# * REPEAT))"
}
for part in "$@"; do
  case "$part" in base|mod|before|cluster) ;; *) echo "未知场景 $part"; exit 2;; esac
done
# Alternate baseline and current builds for the same legacy payload.
for ((round=1; round<=REPEAT; round++)); do
  for part in "$@"; do
    if [[ $part = base || $part = mod ]]; then
      start "$part"
      LEGACY=1 REPEAT=1 measure "$part-legacy" hot many
      stop
    fi
  done
done
for part in "$@"; do
  case "$part" in
    base) continue ;;
    mod)
      start mod
      LEGACY=0 measure mod hot many flood slow
      for r in 100 120 140 200 400 800; do
        RATE=$r REPEAT=1 LEGACY=0 measure mod-steps hot
        if (( r >= 200 )); then RATE=$r REPEAT=1 LEGACY=0 measure mod-steps many; fi
      done
      for backoff in old new; do BACKOFF=$backoff LEGACY=0 measure mod storm; done
      for backoff in none old new; do USERS=400 MEMBERS=5 REPEAT=2 BACKOFF=$backoff LEGACY=0 measure storm400 storm; done ;;
    before)
      if ! docker image inspect "${BEFORE_IMAGE:-tinode-lab:im-47ec8d8}" >/dev/null 2>&1; then
        echo '跳过可选的 before 镜像，未安装'; continue
      fi
      start before
      LEGACY=1 measure before slow
      LEGACY=1 BACKOFF=old measure before storm ;;
    cluster)
      start cluster
      LEGACY=0 measure cluster hot many ;;
  esac
  stop
done
echo "完成，数据在 $BENCH_DIR"
