#!/usr/bin/env bash
# 性能报告的全部对照，依次运行，约 35 分钟。期间不要运行别的负载。
# 前提：镜像 tinode-lab:mod（当前版本）、tinode-lab:base（原版）；有 tinode-lab:im-47ec8d8 时加测慢客户端改动之前的版本。
# 用法：bench/all.sh [base mod before cluster]    结果追加到 reports/perf/final-*.jsonl
set -uo pipefail
cd "$(dirname "$0")/.."; [ $# -gt 0 ] || set -- base mod before cluster
export WARM=${WARM:-10} TIME=${TIME:-30} REPEAT=${REPEAT:-3}
lab() { env SKIP_BUILD=1 "$@" 2>&1 | tail -1; sleep 5; }
for part in "$@"; do case $part in
  base) lab scripts/lab.sh base up
    PROJECT=tinode-lab-base URL=http://127.0.0.1:6070 bench/run.sh final-base hot many
    lab scripts/lab.sh base down ;;
  mod) lab scripts/lab.sh mod up
    bench/run.sh final-mod hot many flood slow
    BACKOFF=old bench/run.sh final-mod storm; sleep 5; BACKOFF=new bench/run.sh final-mod storm
    for r in 200 400 800; do RATE=$r REPEAT=1 bench/run.sh final-mod-steps hot; RATE=$r REPEAT=1 bench/run.sh final-mod-steps many; done
    lab scripts/lab.sh mod down ;;
  before) B="env PROJECT=im-before IMAGE=tinode-lab:im-47ec8d8 HTTP_PORT=6290"
    lab $B scripts/lab.sh mod up   # 版本号与当前源码不同，会提示“版本不符”，属预期
    PROJECT=im-before URL=http://127.0.0.1:6290 bench/run.sh final-before slow
    PROJECT=im-before URL=http://127.0.0.1:6290 BACKOFF=old bench/run.sh final-before storm
    lab $B scripts/lab.sh mod down ;;
  cluster) cp .run/mod.build .run/cluster.build
    C="env PROJECT=im-lead IMAGE=tinode-lab:mod HTTP_PORT=6280 PORT0=6281 PORT1=6282 PORT2=6283"
    lab $C scripts/lab.sh cluster up
    PROJECT=im-lead URL=http://127.0.0.1:6281,http://127.0.0.1:6282,http://127.0.0.1:6283 bench/run.sh final-cluster hot many
    lab $C scripts/lab.sh cluster down ;;
esac; done
