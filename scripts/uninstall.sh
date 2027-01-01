#!/usr/bin/env bash
set -euo pipefail

PINOT_BASE="http://localhost:9002"
PULSAR_FN_NAME="auction-aggregator"

if docker ps --format '{{.Names}}' | grep -Fxq pulsar-standalone; then
  echo "===> Deleting Pulsar function (${PULSAR_FN_NAME})"
  docker exec pulsar-standalone bin/pulsar-admin functions delete \
    --tenant public --namespace default --name "$PULSAR_FN_NAME" >/dev/null 2>&1 || true
  docker exec pulsar-standalone rm -f /tmp/auction_totals_function.py >/dev/null 2>&1 || true
fi

echo "===> Deleting Pinot table & schema on host:9002"
curl -fsS -X DELETE "${PINOT_BASE}/tables/auction_poc?type=REALTIME" >/dev/null || true
curl -fsS -X DELETE "${PINOT_BASE}/schemas/auction_poc" >/dev/null || true
curl -fsS -X DELETE "${PINOT_BASE}/tables/auction_session_totals?type=REALTIME" >/dev/null || true
curl -fsS -X DELETE "${PINOT_BASE}/schemas/auction_session_totals" >/dev/null || true

echo "===> Deleting Pulsar topic (if container exists)"
docker exec pulsar-standalone /bin/bash -lc "bin/pulsar-admin topics delete -f persistent://public/default/auction-bids" >/dev/null 2>&1 || true
docker exec pulsar-standalone /bin/bash -lc "bin/pulsar-admin topics delete -f persistent://public/default/auction-aggregates" >/dev/null 2>&1 || true

echo "===> Bringing stack down (and removing orphans/network/volumes)"
docker compose down -v --remove-orphans || true

echo "===> Defensive cleanup"
docker rm -f pulsar >/dev/null 2>&1 || true
docker network rm auction-poc_default >/dev/null 2>&1 || true

echo "✅ Uninstall complete."
