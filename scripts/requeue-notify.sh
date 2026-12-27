#!/usr/bin/env bash
# Restore only published events still lacking a durable plan. UTC cutoff.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${PROJECT:?请指定集群项目名}"
[[ ${1:-} =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] || { echo '需要 UTC 截止时间，如 2026-01-01T00:00:00Z' >&2; exit 2; }
cutoff=${1%Z}
# Ensure a concurrently republished record can never re-enter this run.
stamp=$(scripts/lab.sh cluster compose exec -T db bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -BN tinode -e "SELECT UTC_TIMESTAMP(3)"')
[[ $stamp =~ ^[0-9-]+\ [0-9:.]+$ ]]
total=0
while true; do
  n=$(printf '%s\n' "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;
    UPDATE (SELECT msgid FROM notify_outbox FORCE INDEX(unplanned)
      WHERE plannedat IS NULL AND canceled=0 AND publishedat < LEAST('$cutoff','$stamp')
      AND expiresat>UTC_TIMESTAMP(3) ORDER BY publishedat LIMIT 500 FOR UPDATE) due
    STRAIGHT_JOIN notify_outbox o FORCE INDEX(PRIMARY) USING(msgid)
    SET o.publishedat=NULL; SELECT ROW_COUNT();" |
    scripts/lab.sh cluster compose exec -T db bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -BN tinode')
  [[ $n =~ ^[0-9]+$ ]]
  total=$((total+n))
  ((n==500)) || break
done
echo "重新排队 $total 条"
