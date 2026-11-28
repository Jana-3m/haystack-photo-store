#!/usr/bin/env bash
# Runs the course checker, including store-kill, cache-kill and partition tests.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./haystack.env; set +a
docker compose up -d --build --wait
python3 haystack_check.py --base "$BASE_URL" --stores "$STORE_CONTAINERS" \
  --cache "$CACHE_CONTAINER" --network "$NETWORK" --json result.json
