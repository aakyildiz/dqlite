#!/bin/bash
# Build, validate and launch the minimal reproductions on Antithesis (one run;
# each timeline runs one of the five repros).
#   launch.sh <max-compute-hours> [extra snouty launch args...]
set -euo pipefail
hours=${1:?usage: launch.sh hours}; shift
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/config"
docker compose build
snouty validate "$here/config"
snouty launch --launcher basic_test \
  --config "$here/config" \
  --fault-tolerance resilient \
  --fault-exclusions '^driver$' \
  --max-compute-hours "$hours" \
  --param attrs.workload=dqlite-repros \
  --param attrs.workload_rev="$(git -C "$here" rev-parse --short HEAD 2>/dev/null || echo unknown)" \
  --param attrs.dqlite_commit="$(sed -n 's/^ARG DQLITE_COMMIT=//p' "$here/Dockerfile")" \
  --param attrs.go_dqlite_commit="$(sed -n 's/^ARG GO_DQLITE_COMMIT=//p' "$here/Dockerfile")" \
  "$@"
