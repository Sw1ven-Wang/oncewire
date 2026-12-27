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
files() { docker run --rm -v "${PROJECT}_uploads:/uploads" --entrypoint bash mysql:8.4 -c "$1"; }
# Killed during extraction, before either dataset was touched.
files 'cd /uploads && mkdir .restore.abcdefgh && cp one .restore.abcdefgh/'
notice=$(lab backup)
archive=$(sed -n 's/^已备份 //p' <<<"$notice")
grep -q '^聊天已停止.*scripts/lab.sh mod up' <<<"$notice" || { echo 'FAIL 缺少停机和启动提示'; exit 1; }
test -d "$archive" && test -s "$archive/uploads.tar" && test -s "$archive/tinode.sql" || { echo 'FAIL 缺少配套备份'; exit 1; }
lab verify "$archive"
test "$(cat "$archive/version")" = 118
if tar -tf "$archive/uploads.tar" | grep -F '.restore.'; then echo 'FAIL 临时解包目录混入正常备份'; exit 1; fi
files 'test ! -e /uploads/.restore.abcdefgh'
clean
lab restore "$archive"
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 118
files 'test "$(cat /uploads/one)" = data && test "$(cat /uploads/.chunked/part)" = partial'
files 'test ! -e /uploads/.restore.abcdefgh'
echo 'PASS 解包中断后正常备份，空卷恢复数据库、附件和分片'
sql <<<"UPDATE tinode.kvmeta SET value=119"
# A version number alone is insufficient to certify a complete 119 snapshot.
if lab backup; then echo 'FAIL 缺少通知表仍可通过备份校验'; exit 1; fi
printf '%s\n' 'CREATE TABLE tinode.messages (notifyroute TINYINT NOT NULL DEFAULT 0); USE tinode;' "$(cat chat/server/db/mysql/notify.sql)" | sql
files 'echo later >/uploads/extra'
printf x >> "$archive/uploads.tar"
if lab restore "$archive"; then echo 'FAIL 损坏的备份被接受'; exit 1; fi
test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 119
files 'test -f /uploads/extra'
echo 'PASS 校验失败不覆盖现有数据'
truncate -s -1 "$archive/uploads.tar"
files 'mkdir /uploads/.restore.ABCDEFGH'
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

# Recreate a cut before kvmeta, and a cut while replacing uploads.
partial() {
  local notice
  notice=$(lab restore "$archive")
  if grep -q '^已备份 ' <<<"$notice"; then echo 'FAIL 中断现场报告为正常备份'; exit 1; fi
  saved=$(sed -n 's/^已另存中断现场 //p' <<<"$notice")
  test -d "$saved" && test -s "$saved/tinode.sql" && test -s "$saved/uploads.tar" || { echo 'FAIL 中断现场未另存'; exit 1; }
  (cd "$saved" && sha256sum -c SHA256SUMS >/dev/null)
  if lab verify "$saved" || lab restore "$saved"; then echo 'FAIL 中断现场被当成配套备份'; exit 1; fi
  test "$(sql <<<"SELECT value FROM tinode.kvmeta")" = 118
  files 'test "$(cat /uploads/one)" = data && test "$(cat /uploads/.chunked/part)" = partial'
  if tar -tf "$saved/uploads.tar" | grep -F '.restore.'; then echo 'FAIL 残留还原目录混入备份'; exit 1; fi
}
sql <<<"DROP TABLE tinode.kvmeta; CREATE TABLE tinode.early (id int); INSERT INTO tinode.early VALUES(17)"
# An invalid view forces a real mysqldump error, even without kvmeta.
sql <<<"CREATE TABLE tinode.source (id int); CREATE VIEW tinode.invalid AS SELECT * FROM tinode.source; DROP TABLE tinode.source"
if lab restore "$archive"; then echo 'FAIL 导出失败仍然覆盖了数据'; exit 1; fi
test "$(sql <<<"SELECT id FROM tinode.early")" = 17
sql <<<"DROP VIEW tinode.invalid"
echo 'PASS 导出失败保留原库'
partial
grep -q 'INSERT INTO `early` VALUES (17)' "$saved/tinode.sql"
tar -tf "$saved/uploads.tar" | grep -q './extra'
echo 'PASS 建立版本表之前中断，另存现有数据后恢复'
files 'cd /uploads && touch .restore.pending && mkdir .restore.interrupted && mv one .restore.interrupted/ && echo other >other'
partial
tar -tf "$saved/uploads.tar" | grep -q './other'
files 'test ! -e /uploads/.restore.interrupted && test ! -e /uploads/other'
echo 'PASS 替换附件时中断，临时文件不进备份'

# Simulate a broken import after the version has already been restored.
broken="$archive/../broken-$PROJECT.sql"
cp "$archive/tinode.sql" "$broken"
printf '\nSELECT * FROM tinode.no_such_table;\n-- Dump completed\n' >> "$broken"
if lab restore "$broken"; then echo 'FAIL 导入错误被忽略'; exit 1; fi
rm "$broken"
partial
lab verify "$(lab backup | sed -n 's/^已备份 //p')"
echo 'PASS 已有版本表的导入中断仍标为不完整，恢复成功后可正常备份'
