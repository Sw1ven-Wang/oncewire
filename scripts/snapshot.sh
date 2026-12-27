#!/usr/bin/env bash
# Shared by the Linux and Windows launchers inside the MySQL utility container.
set -euo pipefail
export MYSQL_PWD=$MYSQL_ROOT_PASSWORD
cd /backup
db() { mysql --host=db --user=root --batch --skip-column-names "$@"; }
version() {
  if [[ $(db -e "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tinode'") = 0 ]]; then
    echo empty
  else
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
  grep -Eq '^(empty|[0-9]+)$' version
  check_sql tinode.sql
  tar -tf uploads.tar >/dev/null
}
legacy=${2:-}
case $1 in
  backup)
    version >version
    if grep -qx empty version; then
      echo '-- Dump completed (empty)' > tinode.sql
    else
      mysqldump --host=db --user=root --single-transaction --databases tinode >tinode.sql
    fi
    tar -cf uploads.tar -C /uploads .
    sha256sum version tinode.sql uploads.tar >SHA256SUMS
    verify ;;
  verify) verify ;;
  restore)
    verify
    if [[ -z $legacy ]]; then
      # Extract before changing either live dataset. Includes hidden chunk files.
      stage=$(mktemp -d /uploads/.restore.XXXXXXXX)
      trap 'rm -rf -- "$stage"' EXIT
      tar -xf uploads.tar -C "$stage"
    fi
    { echo 'DROP DATABASE IF EXISTS tinode;'; cat -- "${legacy:-tinode.sql}"; } | db
    if [[ -z $legacy ]]; then
      test "$(version)" = "$(cat version)"
      find /uploads -mindepth 1 -maxdepth 1 ! -path "$stage" -exec rm -rf -- {} +
      find "$stage" -mindepth 1 -maxdepth 1 -exec mv -t /uploads -- {} +
      chown 1000:1000 /uploads
    fi ;;
  *) exit 2 ;;
esac
