#!/bin/bash
# Local loop: build the coverage images, run the workload for SECONDS, then
# collect logs, assertions and coverage into a fresh directory.
#   local-run.sh [seconds] [out_dir]
# EVENTUALLY_AFTER=<s> runs the eventually after <s> seconds of workload
# (the random eventually rule stays off locally).
set -euo pipefail
secs=${1:-300}
here=$(cd "$(dirname "$0")/.." && pwd)
out=${2:-$here/../runs-local/$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"; out=$(cd "$out" && pwd)
cd "$here/config"
export COMPOSE_FILE=docker-compose.yaml:docker-compose.coverage.yaml
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose build -q
docker compose up -d
docker compose exec -T driver /opt/antithesis/test/v1/main/first_start_workload
echo "waiting for setup complete..."
timeout 600 sh -c 'until docker compose exec -T driver grep -qs antithesis_setup /tmp/sdk.jsonl 2>/dev/null; do
  [ "$(docker inspect -f "{{.State.Running}}" driver)" = true ] || { echo "driver exited during setup"; exit 1; }
  sleep 5; done'
echo "setup complete; running workload for ${secs}s"
end=$((SECONDS + secs))
while [ $SECONDS -lt $end ]; do
  if [ "$(docker inspect -f '{{.State.Running}}' driver)" != true ]; then echo "driver exited"; break; fi
  sleep 5
done
docker compose cp driver:/tmp/sdk.jsonl "$out/sdk-driver.jsonl" || true
docker compose ps -a > "$out/ps.txt"
for n in node1 node2 node3 node4 node5; do
  docker compose cp "$n:/coverage/$n/sdk.jsonl" "$out/sdk-$n.jsonl" 2>/dev/null || true
done
docker compose stop -t 20 >/dev/null
docker compose logs --no-color > "$out/compose.log" 2>&1
# Coverage data from the shared volume.
docker run --rm -v config_coverage:/coverage -v "$out":/out debian:trixie-slim cp -r /coverage /out/ 2>/dev/null || true
# Remove the containers so `launch.sh` (which refuses leftovers) can run.
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
echo "results in $out"
"$here/scripts/check-assertions.sh" "$out"
