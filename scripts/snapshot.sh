#!/usr/bin/env bash
# Shared by the Linux and Windows launchers inside the MySQL utility container.
set -euo pipefail
export MYSQL_PWD=$MYSQL_ROOT_PASSWORD
cd /backup
db() { mysql --host=db --user=root --batch --skip-column-names "$@"; }
version() {
  local exists meta
  exists=$(db -e "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tinode'") || return
  if [[ $exists = 0 ]]; then
    echo empty
    return
  fi
  meta=$(db -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tinode' AND table_name='kvmeta'") || return
  if [[ $meta != 0 ]]; then
    db tinode -e 'SELECT value FROM kvmeta WHERE `key`="version"'
  fi
}
check_sql() {
  test -s "$1" && tail -1 "$1" | grep -q 'Dump completed' || { echo 'SQL 备份不完整' >&2; exit 1; }
}
verify() {
  if [[ -n ${legacy:-} ]]; then
    check_sql "$legacy"
    return
  fi
  # Require the complete list, including the metadata (not just any valid line).
  sha256sum version tinode.sql uploads.tar > /tmp/actual
  test "$(cat SHA256SUMS)" = "$(cat /tmp/actual)"
  if grep -qx partial version; then
    [[ ${1:-} = preserve ]] || { echo '中断现场仅供排查，不能作为备份恢复' >&2; exit 1; }
  else
    grep -Eq '^(empty|[0-9]+)$' version
  fi
  check_sql tinode.sql
  if grep -Eq '^(119|120)$' version; then
    grep -q '^CREATE TABLE `notify_outbox`' tinode.sql
    grep -q '^CREATE TABLE `notify_tasks`' tinode.sql
    grep -q '^  `notifyroute` tinyint' tinode.sql
  fi
  if grep -qx 120 version; then
    grep -q '^CREATE TABLE `cluster_rollouts`' tinode.sql
    grep -q "'min_adapter'" tinode.sql
  fi
  tar -tf uploads.tar >/dev/null
}
legacy=${2:-}
case $1 in
  backup|preserve)
    current=$(version)
    if [[ -z $current || -e /uploads/.restore.pending ]]; then
      [[ $1 = preserve ]] || { echo '恢复尚未完成，请先用完整备份恢复' >&2; exit 1; }
      echo partial >version
    else
      # An interrupted extraction left only scratch space, not a partial restore.
      find /uploads -mindepth 1 -maxdepth 1 -type d -name '.restore.*' -exec rm -rf -- {} +
      echo "$current" >version
    fi
    if [[ $current = empty ]]; then
      echo '-- Dump completed (empty)' > tinode.sql
    else
      mysqldump --host=db --user=root --single-transaction --databases tinode >tinode.sql
    fi
    tar -cf uploads.tar --exclude='./.restore.*' -C /uploads .
    sha256sum version tinode.sql uploads.tar >SHA256SUMS
    verify "$1" ;;
  verify) verify ;;
  restore)
    verify
    if [[ -z $legacy ]]; then
      # Extract before changing either live dataset. Includes hidden chunk files.
      stage=$(mktemp -d /uploads/.restore.XXXXXXXX)
      trap 'rm -rf -- "$stage"' EXIT
      tar -xf uploads.tar -C "$stage"
    fi
    # A valid kvmeta row alone does not prove that the rest of the import finished.
    touch /uploads/.restore.pending
    sync -f /uploads
    { echo 'DROP DATABASE IF EXISTS tinode;'; cat -- "${legacy:-tinode.sql}"; } | db
    if [[ -z $legacy ]]; then
      test "$(version)" = "$(cat version)"
      if grep -Eq '^(119|120)$' version; then
        db tinode -e 'SELECT notifyroute FROM messages LIMIT 0; SELECT msgid FROM notify_outbox LIMIT 0; SELECT msgid FROM notify_tasks LIMIT 0'
      fi
      if grep -qx 120 version; then
        db tinode -e 'SELECT step FROM cluster_rollouts LIMIT 0'
        test "$(db tinode -e 'SELECT value FROM kvmeta WHERE `key`="min_adapter"')" = 119
      fi
      find /uploads -mindepth 1 -maxdepth 1 ! -path "$stage" ! -name .restore.pending -exec rm -rf -- {} +
      find "$stage" -mindepth 1 -maxdepth 1 -exec mv -t /uploads -- {} +
      chown 1000:1000 /uploads
      sync -f /uploads
    fi
    rm /uploads/.restore.pending
    sync -f /uploads ;;
  *) exit 2 ;;
esac
