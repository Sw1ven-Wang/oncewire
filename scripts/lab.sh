#!/usr/bin/env bash
# 用法：scripts/lab.sh <mod|base|cluster|fault> <up|down|status|logs|build|compose ...>
#        scripts/lab.sh <mod|cluster> <backup|verify|upgrade>   upgrade=停服务、备份到 .run/、再升级旧库
#        scripts/lab.sh <mod|base|cluster> restore <备份目录或旧版 .sql>  用备份替换当前数据；替换前会再备份一次
#   mod=改造版单机 :6060   base=原版对照 :6070   cluster=改造版三节点 :6080（节点 6081-6083）
#   fault=故障注入构建 :6065，仅供 T04，独立数据卷
# down 只停容器，数据卷始终保留。
set -euo pipefail
cd "$(dirname "$0")/.."; ROOT=$PWD
MODE=${1:-mod}; ACTION=${2:-up}; shift $(( $# < 2 ? $# : 2 ))
FILE=deploy/compose.yml; TAG=mod; CTX=$ROOT
case $MODE in
  mod) export HTTP_PORT=${HTTP_PORT:-6060} ;;
  base) export HTTP_PORT=${HTTP_PORT:-6070}; TAG=base; CTX=$ROOT/.cache/baseline ;;
  fault) export HTTP_PORT=${HTTP_PORT:-6065}; TAG=fault; GO_TAGS='mysql faultinject' ;;
  cluster) export HTTP_PORT=${HTTP_PORT:-6080} PORT0=${PORT0:-6081} PORT1=${PORT1:-6082} PORT2=${PORT2:-6083}; FILE=deploy/compose.cluster.yml ;;
  *) sed -n 2,7p "$0"; exit 2 ;;
esac
export IMAGE=${IMAGE:-tinode-lab:$TAG}
files=(-f "$FILE")
if [[ $MODE == cluster && ${RATE_REDIS:-0} == 1 ]]; then
  files+=(-f deploy/compose.redis.yml)
fi
if [[ $MODE == cluster && ${NOTIFY_KAFKA:-0} == 1 ]]; then
  files+=(-f deploy/compose.notify.yml)
  if [[ ${NOTIFY_FIXTURE:-0} == 1 ]]; then
    files+=(-f deploy/compose.notify-test.yml)
    if [[ ${NOTIFY_LOCKS:-0} == 1 ]]; then
      files+=(-f deploy/compose.notify-locks.yml)
    fi
  fi
fi
dc() { docker compose -p "${PROJECT:-tinode-lab-$MODE}" "${files[@]}" "$@"; }
build() {
  if [ "$MODE" = base ]; then
    rm -rf "$CTX"; mkdir -p "$CTX"; git archive upstream-baseline chat webapp | tar x -C "$CTX"
    ID=0.25.5-upstream
  else
    ID="im-$(git describe --always --dirty --exclude '*' 2>/dev/null || echo nogit)"
    # 网页缓存按构建号更新，无法用提交号区分的构建加上时间。
    case $ID in *-dirty|*-nogit) ID="$ID-$(date +%Y%m%d%H%M%S)" ;; esac
    if [ "$TAG" = fault ]; then
      head=$(git rev-parse HEAD)
      [ -z "$(git status --porcelain --untracked-files=normal -- chat webapp deploy scripts)" ] ||
        { echo '故障构建要求产品源码和构建脚本与提交一致'; exit 1; }
      ID="im-$head-fault"
    fi
  fi
  echo "从源码构建 $IMAGE（$ID）"
  docker build -q -f deploy/Dockerfile --build-arg "BUILD_ID=$ID" --build-arg "GO_TAGS=${GO_TAGS:-mysql}" -t "$IMAGE" "$CTX" >/dev/null
  mkdir -p .run; echo "$ID" > ".run/$TAG.build"
}
# MSG_RATE=0：关闭单账号限速，只供需要快速写入大量消息的 M1–M3 测试套件使用。
if [ -n "${MSG_RATE:-}" ]; then
  mkdir -p .run; SRC=tinode; [ "$MODE" != cluster ] || SRC=tinode-cluster
  export CONF=$ROOT/.run/$SRC-rate.conf; sed "s/\"user_msg_rate\": [0-9.]*/\"user_msg_rate\": $MSG_RATE/" "deploy/$SRC.conf" >"$CONF"; chmod a+r "$CONF"
fi
chmod a+r deploy/*.conf # 容器内以非 root 运行，避免受 umask 077 影响
snapshot() {
  local action=$1 path=$2 target=/backup option=:ro legacy=
  if [ -d "$path" ]; then
    path=$(cd "$path" && pwd)
  elif [ -f "$path" ] && [[ $path == *.sql ]] && [ ! -f "$(dirname "$path")/SHA256SUMS" ]; then
    path=$(cd "$(dirname "$path")" && pwd)/$(basename "$path")
    target=/backup/legacy.sql; legacy=legacy.sql
  else
    echo "请指定备份目录或旧版 .sql 文件" >&2; return 1
  fi
  if [[ $action = backup || $action = preserve ]]; then option=; fi
  dc -f deploy/compose.backup.yml run --rm --no-deps -T -v "$path:$target$option" db "$action" "$legacy"
}
backup() {
  mkdir -p .run
  local dir
  dir=$(mktemp -d ".run/backup-$MODE-$(date +%Y%m%d-%H%M%S)-XXXXXX")
  dc down
  dc up -d --wait db
  snapshot "${1:-backup}" "$dir"
  if grep -qx partial "$dir/version"; then
    echo "已另存中断现场 $dir"
  else
    echo "已备份 $dir"
  fi
}
case $ACTION in
  build) build ;;
  up)
    [ -n "${SKIP_BUILD:-}" ] || build
    dc up -d --remove-orphans || { dc logs --tail 5 init; echo "若提示 Wrong DB version，请运行：$0 $MODE upgrade"; exit 1; }
    for _ in $(seq 60); do got=$(curl -fsS "http://127.0.0.1:$HTTP_PORT/build-id.txt" 2>/dev/null) && break; sleep 1; done
    want=$(cat ".run/$TAG.build" 2>/dev/null || true)
    if [ -n "${SKIP_BUILD:-}" ] && [ -n "${EXPECTED_BUILD:-}" ]; then want=$EXPECTED_BUILD; fi
    [ "$MODE" != cluster ] || sleep 2 # 各节点互相确认满一个租约期后才开始服务
    [ -n "${got:-}" ] || { echo "启动失败，日志如下："; dc logs --tail 40; exit 1; }
    [ "$got" = "$want" ] || { echo "版本不符：期望 $want，实际 $got"; exit 1; }
    echo "已就绪 http://localhost:$HTTP_PORT  版本 $got  演示账号 alice/alice123 bob/bob123 carol/carol123" ;;
  backup)
    backup
    echo "聊天已停止。运行 scripts/lab.sh $MODE up 启动聊天。" ;;
  verify) snapshot verify "${1:-}"; echo "校验通过 $1" ;;
  restore)
    snapshot verify "${1:-}"
    backup preserve
    snapshot restore "$1"
    echo "已恢复 $1。请启动与该备份相同版本的程序。" ;;
  upgrade) backup; INIT_FLAGS=--upgrade "$ROOT/scripts/lab.sh" "$MODE" up ;;
  down) dc down ;;
  status) dc ps ;;
  logs) dc logs --tail "${1:-100}" ;;
  compose) dc "$@" ;;
  *) sed -n 2,7p "$0"; exit 2 ;;
esac
