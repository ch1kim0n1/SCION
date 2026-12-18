#!/usr/bin/env bash
# High-availability drills against a three-node CockroachDB cluster (docker/compose.ha.yml).
#
#   scripts/ha-drill.sh [db-node-kill|server-kill|combined|sustained] [duration-s] [rate]
#
# Each drill runs the soak (crates/scion-conformance/examples/soak.rs) with fault events, then
# reconciles every acknowledged land. Results go to docs/benchmarks/ha-<drill>.{json,md}.
# The stack must be up: docker compose -f docker/compose.ha.yml up -d --wait
set -euo pipefail
cd "$(dirname "$0")/.."

DRILL="${1:-db-node-kill}"
DURATION="${2:-180}"
RATE="${3:-40}"
WRITERS="${WRITERS:-200}"
SERVERS="${SERVERS:-3}"

export SCION_TEST_CRDB_URL='postgresql://root@localhost:26261,localhost:26262,localhost:26263/defaultdb?sslmode=disable'
export SCION_TEST_S3_ENDPOINT=http://localhost:9010
export SCION_TEST_S3_ACCESS_KEY=minioadmin SCION_TEST_S3_SECRET_KEY=minioadmin
export SCION_TEST_S3_BUCKET=scion-test SCION_TEST_S3_REGION=us-east-1

cargo build --release --example soak -p scion-conformance >/dev/null

third=$((DURATION / 3))
events=()
case "$DRILL" in
  db-node-kill)
    # Hard-kill the gateway node (the first host of the URL, which every pooled connection
    # uses) a third of the way in; bring it back at two thirds. Connections must move to the
    # surviving nodes and leases must move off the dead one.
    events+=(--event "${third}:sh:docker kill scion-ha-roach1-1")
    events+=(--event "$((2 * third)):sh:docker start scion-ha-roach1-1")
    ;;
  server-kill)
    events+=(--event "${third}:kill-server:1")
    events+=(--event "$((2 * third)):restart-server:1")
    ;;
  combined)
    events+=(--event "${third}:sh:docker kill scion-ha-roach3-1")
    events+=(--event "$((third + 10)):kill-server:0")
    events+=(--event "$((2 * third)):restart-server:0")
    events+=(--event "$((2 * third + 10)):sh:docker start scion-ha-roach3-1")
    ;;
  sustained) ;;
  *) echo "unknown drill $DRILL" >&2; exit 2 ;;
esac

./target/release/examples/soak --backend durable --servers "$SERVERS" --writers "$WRITERS" \
  --duration-s "$DURATION" --rate "$RATE" --window-s 10 --land-batch 64 \
  "${events[@]}" \
  --json "docs/benchmarks/ha-${DRILL}.json" --markdown "docs/benchmarks/ha-${DRILL}.md"
