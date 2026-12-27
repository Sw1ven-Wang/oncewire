#!/usr/bin/env bash
# This drill owns every resource it removes, including the restore target.
set -euo pipefail
cd "$(dirname "$0")/.."
key=$(python3 -c 'import secrets;print(secrets.token_hex(6))')
export PROJECT=im-dev-s2-$key IMAGE=im-dev:s2-$key HTTP_PORT=6530 PORT0=6531 PORT1=6532 PORT2=6533
export BASE=http://127.0.0.1:6530 NOTIFY_KAFKA=1 NOTIFY_FIXTURE=1 MSG_RATE=0 GO_TAGS='mysql faultinject'
unset CONF INIT_FLAGS RATE_REDIS ONCEWIRE_NOTIFY_MODE ONCEWIRE_NOTIFY_TTL SKIP_BUILD
head=$(git describe --always --dirty --exclude '*')
[[ $head != *dirty && -z $(docker volume ls -q --filter "name=^${PROJECT}_") ]]
mkdir -p .run
temp=$(mktemp -d .run/notify-rollback-XXXXXX)
export NOTIFY_COHORT=$temp/login
new=$IMAGE
old=im-dev:before-$key
logs=$temp/run.log
lab(){ scripts/lab.sh "$@" >>"$logs" 2>&1; }
cleanup(){
  IMAGE=$new lab cluster compose down -v --remove-orphans || true
  docker image rm "$old" "$new" >/dev/null 2>&1 || true
  rm -rf "$temp"
}
trap cleanup EXIT
sql(){ printf '%s\n' "$1" | docker exec -i "$PROJECT-db-1" bash -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -BN tinode'; }
stage(){ echo "$(date -u +%FT%TZ) $*"; }
snapshot(){
  sql 'SELECT (SELECT COUNT(*) FROM notify_outbox),(SELECT COUNT(*) FROM notify_tasks),(SELECT COUNT(*) FROM messages WHERE notifyroute=1),(SELECT COUNT(*) FROM notify_outbox WHERE reason="rollback")'
}
stage build "im-$head" im-3da460b
mkdir "$temp/src"
git archive 3da460b chat webapp deploy/Dockerfile .dockerignore | tar -x -C "$temp/src"
docker build -q -t "$old" --build-arg BUILD_ID=im-3da460b -f "$temp/src/deploy/Dockerfile" "$temp/src" >>"$logs" 2>&1
lab cluster up
node tests/notify-rollback.mjs before
stage stop-ingress
lab cluster compose stop gateway tinode-0 tinode-1 tinode-2
test "$(sql 'SELECT COUNT(*) FROM notify_outbox WHERE purgeat IS NULL')" = 3
sql "UPDATE notify_outbox SET plannedat=UTC_TIMESTAMP(3),reason='rollback',canceled=1,purgeat=UTC_TIMESTAMP(3)+INTERVAL 2 MINUTE WHERE plannedat IS NULL"
test "$(sql 'SELECT COUNT(*) FROM notify_outbox WHERE purgeat IS NULL')" = 0
stage off
export SKIP_BUILD=1 ONCEWIRE_NOTIFY_MODE=off
lab cluster up
node tests/notify-rollback.mjs off
ONCEWIRE_NOTIFY_MODE=kafka lab cluster compose up -d --no-deps tinode-2
sleep 4
if scripts/check-notify.sh >"$temp/check" 2>&1; then exit 1; fi
grep -q '节点通知配置不一致' "$temp/check"
stage mismatch-detected
before=$(snapshot)
lab cluster backup
backup=$(sed -n 's/^已备份 //p' "$logs" | tail -1)
test "$(cat "$backup/version")" = 119
lab cluster verify "$backup"
lab cluster restore "$backup"
test "$(snapshot)" = "$before"
stage restored "$before"
sql 'UPDATE kvmeta SET value="118" WHERE `key`="version" AND value="119"'
lab cluster down
export IMAGE=$old EXPECTED_BUILD=im-3da460b
lab mod up
stage old-binary "$(curl -fsS "$BASE/build-id.txt")"
node tests/notify-rollback.mjs old
lab mod down
export IMAGE=$new EXPECTED_BUILD=im-$head
lab mod upgrade
test "$(sql 'SELECT value FROM kvmeta WHERE `key`="version"')" = 119
test "$(snapshot)" = "$before"
stage upgraded-again "$(curl -fsS "$BASE/build-id.txt")"
node tests/notify-rollback.mjs again
stage done
