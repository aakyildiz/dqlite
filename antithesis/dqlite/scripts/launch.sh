#!/bin/bash
# Build, validate and launch the dqlite workload on Antithesis.
#   launch.sh <max-compute-hours> [extra snouty launch args...]
set -euo pipefail
hours=${1:?usage: launch.sh <max-compute-hours> [args...]}; shift
here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here/config"
unset COMPOSE_FILE
docker compose build
snouty validate "$here/config"
dqlite_commit=$(sed -n 's/^ARG DQLITE_COMMIT=//p' "$here/node/Dockerfile")
go_dqlite_commit=$(sed -n 's/^ARG GO_DQLITE_COMMIT=//p' "$here/node/Dockerfile")
workload_rev=$(git -C "$here" rev-parse --short HEAD 2>/dev/null || echo unknown)
snouty launch --launcher basic_test \
  --config "$here/config" \
  --fault-tolerance high_availability \
  --fault-exclusions '^driver$' \
  --max-compute-hours "$hours" \
  --param attrs.workload=dqlite-5node \
  --param attrs.workload_rev="$workload_rev" \
  --param attrs.dqlite_commit="$dqlite_commit" \
  --param attrs.go_dqlite_commit="$go_dqlite_commit" \
  --param attrs.plugin_version=0.2.3 \
  "$@"
