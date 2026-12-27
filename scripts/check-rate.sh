#!/usr/bin/env bash
# Compare the running nodes. Never print an address or password.
set -euo pipefail
cd "$(dirname "$0")/.."
mismatch=0
for node in tinode-0 tinode-1 tinode-2; do
  config=$(scripts/lab.sh cluster compose exec -T "$node" sh -ec '
    body=$(wget -qO- http://127.0.0.1:6061/metrics)
    for key in redis per_second burst; do
      value=$(printf "%s\n" "$body" | awk -v k="tinode_rate_$key" '\''$1==k {print $2}'\'')
      test -n "$value" || exit 2
      printf "%s=%s " "$key" "$value"
    done
    printf "target="
    printf %s "${ONCEWIRE_RATE_REDIS_ADDR:-}" | sha256sum | cut -c1-16
  ')
  printf '%s %s\n' "$node" "$config"
  if [[ $node == tinode-0 ]]; then first=$config; elif [[ $first != "$config" ]]; then mismatch=1; fi
done
if ((mismatch)); then echo '节点限流配置不一致' >&2; exit 1; fi
