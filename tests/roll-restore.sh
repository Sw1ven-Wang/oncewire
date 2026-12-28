#!/bin/bash
# Restore a verified online snapshot only into a new, randomly named lab.
set -euo pipefail
cd "$(dirname "$0")/.."
snap=${1:?snapshot directory}
[[ $snap == .run/k8s/online-* && -f $snap/SHA256SUMS ]]
export PROJECT=im-dev-replay-$(python3 -c 'import secrets;print(secrets.token_hex(6))')
export IMAGE=im-dev:recovery-054cbb9 EXPECTED_BUILD=im-054cbb9 SKIP_BUILD=1
export HTTP_PORT=6565 PORT0=6566 PORT1=6567 PORT2=6568 BASE=http://127.0.0.1:6565
test -z "$(docker volume ls -q --filter name="^${PROJECT}_")"
log=.run/k8s/replay.log
cleanup(){ scripts/lab.sh mod compose down -v >>"$log" 2>&1; }
trap cleanup EXIT
date -u
scripts/lab.sh mod verify "$snap" >"$log" 2>&1
scripts/lab.sh mod restore "$snap" >>"$log" 2>&1
scripts/lab.sh mod up >>"$log" 2>&1
node tests/m6-upgrade-data.mjs check
node tests/m6-upgrade-data.mjs new
if [[ ${REPLAY_CHUNKS:-} == 1 ]]; then node tests/roll-chunks.mjs replay; fi
date -u
