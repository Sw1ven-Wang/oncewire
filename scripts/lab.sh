#!/usr/bin/env bash
# 用法：scripts/lab.sh <mod|base|cluster> <up|down|status|logs|build|compose ...>
#   mod=改造版单机 :6060   base=原版对照 :6070   cluster=改造版三节点 :6080（节点 6081-6083）
# down 只停容器，数据卷始终保留。
set -euo pipefail
cd "$(dirname "$0")/.."; ROOT=$PWD
MODE=${1:-mod}; ACTION=${2:-up}; shift $(( $# < 2 ? $# : 2 ))
FILE=deploy/compose.yml; TAG=mod; CTX=$ROOT
case $MODE in
  mod) export HTTP_PORT=${HTTP_PORT:-6060} ;;
  base) export HTTP_PORT=${HTTP_PORT:-6070}; TAG=base; CTX=$ROOT/.cache/baseline ;;
  cluster) export HTTP_PORT=${HTTP_PORT:-6080} PORT0=${PORT0:-6081} PORT1=${PORT1:-6082} PORT2=${PORT2:-6083}; FILE=deploy/compose.cluster.yml ;;
  *) sed -n 2,4p "$0"; exit 2 ;;
esac
export IMAGE=${IMAGE:-tinode-lab:$TAG}
dc() { docker compose -p "${PROJECT:-tinode-lab-$MODE}" -f "$FILE" "$@"; }
build() {
  if [ "$MODE" = base ]; then
    rm -rf "$CTX"; mkdir -p "$CTX"; git archive upstream-baseline chat webapp | tar x -C "$CTX"
    ID=0.25.5-upstream
  else
    ID="im-$(git describe --always --dirty --exclude '*' 2>/dev/null || echo nogit)"
  fi
  echo "从源码构建 $IMAGE（$ID）"
  docker build -q -f deploy/Dockerfile --build-arg "BUILD_ID=$ID" -t "$IMAGE" "$CTX" >/dev/null
  mkdir -p .run; echo "$ID" > ".run/$TAG.build"
}
chmod a+r deploy/*.conf # 容器内以非 root 运行，避免受 umask 077 影响
case $ACTION in
  build) build ;;
  up)
    [ -n "${SKIP_BUILD:-}" ] || build
    dc up -d --remove-orphans
    for _ in $(seq 60); do got=$(curl -fsS "http://127.0.0.1:$HTTP_PORT/build-id.txt" 2>/dev/null) && break; sleep 1; done
    want=$(cat ".run/$TAG.build" 2>/dev/null || true)
    [ -n "${got:-}" ] || { echo "启动失败，日志如下："; dc logs --tail 40; exit 1; }
    [ "$got" = "$want" ] || { echo "版本不符：期望 $want，实际 $got"; exit 1; }
    echo "已就绪 http://localhost:$HTTP_PORT  版本 $got  演示账号 alice/alice123 bob/bob123 carol/carol123" ;;
  down) dc down ;;
  status) dc ps ;;
  logs) dc logs --tail "${1:-100}" ;;
  compose) dc "$@" ;;
  *) sed -n 2,4p "$0"; exit 2 ;;
esac
