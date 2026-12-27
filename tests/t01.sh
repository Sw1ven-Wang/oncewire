#!/usr/bin/env bash
# T01. Disposable deployment, with no existing data or inherited build markers.
set -euo pipefail
cd "$(dirname "$0")/.."
export PROJECT=${PROJECT:-im-t01} HTTP_PORT=${HTTP_PORT:-6296} IMAGE=${IMAGE:-im-t01:mod}
export BASE=http://127.0.0.1:$HTTP_PORT EVIDENCE_DIR=${EVIDENCE_DIR:-.run/t01}
unset SKIP_BUILD MSG_RATE
case "$PROJECT" in tinode-lab-*|'') exit 2;; esac
test -z "$(docker volume ls -q --filter name="^${PROJECT}_")" || { echo '请使用空项目'; exit 1; }
trap 'scripts/lab.sh mod compose down -v' EXIT
scripts/lab.sh mod up >/dev/null
node tests/m1-restart.mjs
node tests/run-m1.mjs --browser-only
