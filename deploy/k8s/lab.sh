#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ ${1:-} == roll ]]; then
  shift
  exec python3 -B deploy/k8s/roll.py "$@"
fi
exec python3 -B deploy/k8s/lab.py "$@"
