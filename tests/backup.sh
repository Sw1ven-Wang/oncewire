#!/usr/bin/env bash
# Disposable project only, no application image needed.
set -euo pipefail
cd "$(dirname "$0")/.."
export PROJECT=${PROJECT:-im-backup-test} IMAGE=${IMAGE:-unused} HTTP_PORT=${HTTP_PORT:-6295}
case "$PROJECT" in tinode-lab-*|'') exit 2;; esac
lab() { scripts/lab.sh mod "$@"; }
dc() { lab compose "$@"; }
sql() { dc exec -T db bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N' ; }
test -z "$(docker volume ls -q --filter name="^${PROJECT}_")" || { echo '需要空项目'; exit 1; }
clean() { dc down -v >/dev/null 2>&1; }
trap clean EXIT
dc up -d --wait db
sql <<<"CREATE DATABASE tinode; CREATE TABLE tinode.kvmeta (\`key\` VARCHAR(20), value INT); INSERT INTO tinode.kvmeta VALUES('version',118)"
# Initialize a named Compose volume without building the web image.
IMAGE=mysql:8.4 dc run --rm -T --no-deps --entrypoint bash tinode -c 'cd /data/uploads; mkdir .chunked; echo data >one; echo partial >.chunked/part'
notice=$(lab backup)
archive=$(sed -n 's/^已备份 //p' <<<"$notice")
grep -q '^聊天已停止.*scripts/lab.sh mod up' <<<"$notice" || { echo 'FAIL 缺少停机和启动提示'; exit 1; }
test -d "$archive" && test -s "$archive/uploads.tar" && test -s "$archive/tinode.sql" || { echo 'FAIL 缺少配套备份'; exit 1; }
lab verify "$archive"
clean
lab restore "$archive"
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 118
files() { docker run --rm -v "${PROJECT}_uploads:/uploads" --entrypoint bash mysql:8.4 -c "$1"; }
files 'test "$(cat /uploads/one)" = data && test "$(cat /uploads/.chunked/part)" = partial'
echo 'PASS 空卷恢复数据库、附件和分片'
sql <<<"UPDATE tinode.kvmeta SET value=119"
files 'echo later >/uploads/extra'
printf x >> "$archive/uploads.tar"
if lab restore "$archive"; then echo 'FAIL 损坏的备份被接受'; exit 1; fi
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 119
files 'test -f /uploads/extra'
echo 'PASS 校验失败不覆盖现有数据'
truncate -s -1 "$archive/uploads.tar"
notice=$(lab restore "$archive")
if grep -q '^聊天已停止' <<<"$notice"; then echo 'FAIL 自动备份重复显示停机提示'; exit 1; fi
previous=$(sed -n 's/^已备份 //p' <<<"$notice")
test "$previous" != "$archive" && test -d "$previous"
files 'test ! -e /uploads/extra'
lab restore "$previous"
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 119
files 'test -f /uploads/extra'
echo 'PASS 恢复前的配套备份可回读'
cp "$archive/tinode.sql" "$archive/../legacy-$PROJECT.sql"
lab restore "$archive/../legacy-$PROJECT.sql"
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 118
files 'test -f /uploads/extra'
echo 'PASS 旧 SQL 只恢复数据库'
