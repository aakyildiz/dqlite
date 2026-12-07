#!/bin/bash
# Run one minimal reproduction locally and print its verdict.
#   run-local.sh NN [duration]     e.g. run-local.sh 03 120s
# Env passed through: REPRO_MODE (02: reset|burst), REPRO_TX (03: read|write),
# REPRO_WRITERS (01), REPRO_PAUSE (01).
set -euo pipefail
n=${1:?usage: run-local.sh NN [duration]}
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/config"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose build -q
docker compose up -d
envs=()
[ -n "${2:-}" ] && envs+=(-e "REPRO_DURATION=$2")
for v in REPRO_MODE REPRO_TX REPRO_WRITERS REPRO_PAUSE; do [ -n "${!v:-}" ] && envs+=(-e "$v=${!v}"); done
log=$(mktemp)
docker compose exec -T "${envs[@]}" driver "/opt/antithesis/test/v1/repros/singleton_driver_$n" 2>&1 | tee "$log" | grep --line-buffered -vE 'go-dqlite WARN' || true
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
grep -E '^(NOT )?REPRODUCED' "$log" || { echo "no verdict (repro crashed?)"; exit 1; }
