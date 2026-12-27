#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${PROJECT:?请指定集群项目名}"
for node in tinode-0 tinode-1 tinode-2; do
  conf=$(scripts/lab.sh cluster compose exec -T "$node" sh -ec '
    body=$(wget -qO- http://127.0.0.1:6061/metrics)
    mode=$(printf "%s\n" "$body" | awk '\''$1=="tinode_notify_enabled"{print $2}'\'')
    test "$mode" = 0 || test "$mode" = 1
    printf "enabled=%s " "$mode"
    if test "$mode" = 1; then
      printf "ttl=%s target=" "${ONCEWIRE_NOTIFY_TTL:-6h}"
      printf %s "$ONCEWIRE_NOTIFY_BROKERS" | sha256sum | cut -c1-16
    fi
  ')
  printf '%s %s\n' "$node" "$conf"
  if [[ $node == tinode-0 ]]; then first=$conf; elif [[ $conf != "$first" ]]; then mismatch=yes; fi
done
if [[ ${mismatch:-} == yes ]]; then echo '节点通知配置不一致' >&2; exit 1; fi
