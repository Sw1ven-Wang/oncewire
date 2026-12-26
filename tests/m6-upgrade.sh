#!/usr/bin/env bash
# T14：在独立副本上演练 原版库 → 改造版升级 → 回退原版 → 再次升级。用法：tests/m6-upgrade.sh
# 只使用项目名 im-drill 的容器和数据卷（端口 6290），结束后删除。
set -euo pipefail
cd "$(dirname "$0")/.."; export PROJECT=im-drill HTTP_PORT=6290 SKIP_BUILD=1 BASE=http://127.0.0.1:6290
docker image inspect tinode-lab:base >/dev/null 2>&1 || (unset SKIP_BUILD; HTTP_PORT=6290 scripts/lab.sh base build)
docker image inspect tinode-lab:mod >/dev/null 2>&1 || (unset SKIP_BUILD; scripts/lab.sh mod build)
clean() { IMAGE=none docker compose -p im-drill -f deploy/compose.yml down -v >/dev/null 2>&1; }
trap clean EXIT; clean
say() { echo "== $*"; }
ver() { docker exec im-drill-db-1 mysql -uroot -ptinode-local tinode -N -e "SELECT value FROM kvmeta WHERE \`key\`='version'" 2>/dev/null; }
quiet() { "$@" >.run/drill.log 2>&1 || { tail -20 .run/drill.log; return 1; }; }
say "1 原版建库并写入"; quiet scripts/lab.sh base up; node tests/m6-upgrade-data.mjs write; echo "库版本 $(ver)"; OLD=$(ver)
say "2 不升级直接启动改造版：应当拒绝"; quiet scripts/lab.sh base down
if scripts/lab.sh mod up >.run/drill.log 2>&1; then echo "FAIL 旧库竟被直接使用"; exit 1; fi
grep -q 'Wrong DB version' .run/drill.log && [ "$(ver)" = "$OLD" ] && echo "PASS 拒绝启动，旧库未改动"
say "3 升级"; scripts/lab.sh mod upgrade >.run/drill.log 2>&1 || { tail -20 .run/drill.log; exit 1; }
BACKUP=$(sed -n 's/^已备份 //p' .run/drill.log); echo "库版本 $(ver)，备份 $BACKUP"; node tests/m6-upgrade-data.mjs check; node tests/m6-upgrade-data.mjs new
say "4 回退到原版"; quiet scripts/lab.sh mod restore "$BACKUP"; [ "$(ver)" = "$OLD" ] && echo "PASS 库版本回到 $OLD"
quiet scripts/lab.sh base up; node tests/m6-upgrade-data.mjs check
say "5 再次升级"; quiet scripts/lab.sh base down; quiet scripts/lab.sh mod upgrade; echo "库版本 $(ver)"; node tests/m6-upgrade-data.mjs check; node tests/m6-upgrade-data.mjs new
echo "T14 演练完成"
