#!/usr/bin/env bash
# T14 uses an empty disposable project, with no prior images or .run files required.
set -euo pipefail
cd "$(dirname "$0")/.."
export PROJECT=${PROJECT:-im-drill} HTTP_PORT=${HTTP_PORT:-6290}
export BASE=http://127.0.0.1:$HTTP_PORT IMAGE=${IMAGE:-im-drill:local}
unset SKIP_BUILD
case "$PROJECT" in tinode-lab-*|'') exit 2;; esac
test -z "$(docker volume ls -q --filter name="^${PROJECT}_")" || { echo '请使用空项目'; exit 1; }
mkdir -p .run
clean() { scripts/lab.sh mod compose down -v >/dev/null 2>&1; }
trap clean EXIT
quiet() { "$@" >.run/drill.log 2>&1 || { echo '演练失败，详见 .run/drill.log'; return 1; }; }
version() {
  local db build
  db=$(scripts/lab.sh mod compose exec -T db bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N tinode' <<<"SELECT value FROM kvmeta WHERE \`key\`='version'")
  test "$db" = "$1"
  build=$(curl -fsS "$BASE/build-id.txt")
  test "$build" = "$(cat ".run/$2.build")"
  echo "PASS 数据库 $db，程序 $build"
}
echo '1 原版建库并写入'
quiet scripts/lab.sh base up
version 116 base
node tests/m6-upgrade-data.mjs write
echo '2 验证改造版拒绝未升级的库'
quiet scripts/lab.sh base down
quiet scripts/lab.sh mod build
if SKIP_BUILD=1 scripts/lab.sh mod up >.run/drill.log 2>&1; then echo 'FAIL 未拒绝旧库'; exit 1; fi
grep -q 'Wrong DB version' .run/drill.log
echo '3 升级并检查原数据'
SKIP_BUILD=1 quiet scripts/lab.sh mod upgrade
backup=$(sed -n 's/^已备份 //p' .run/drill.log)
test "$(cat "$backup/version")" = 116
quiet scripts/lab.sh mod verify "$backup"
version 119 mod
node tests/m6-upgrade-data.mjs check
node tests/m6-upgrade-data.mjs new
echo '4 回退并核对原版，再用空卷还原'
quiet scripts/lab.sh mod restore "$backup"
quiet scripts/lab.sh base up
version 116 base
node tests/m6-upgrade-data.mjs check
clean
quiet scripts/lab.sh mod restore "$backup"
SKIP_BUILD=1 quiet scripts/lab.sh base up
version 116 base
node tests/m6-upgrade-data.mjs check
echo '5 从源码重新构建并再次升级'
quiet scripts/lab.sh base down
quiet scripts/lab.sh mod build
stamp=$(cat .run/mod.build)
head=$(git describe --always --dirty --exclude '*')
case "$stamp" in "im-$head"|"im-$head"-*) ;; *) echo 'FAIL 构建版本不符'; exit 1;; esac
SKIP_BUILD=1 quiet scripts/lab.sh mod upgrade
version 119 mod
node tests/m6-upgrade-data.mjs check
node tests/m6-upgrade-data.mjs new
echo 'T14 演练完成'
