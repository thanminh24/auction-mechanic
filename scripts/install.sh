#!/usr/bin/env bash
set -euo pipefail

# Resolve repo root (scripts/ is under repo root)
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PINOT_HOST="localhost"
PINOT_PORT_HOST=9002         # host port mapped to controller:9000 inside mini
PINOT_BASE="http://${PINOT_HOST}:${PINOT_PORT_HOST}"
PULSAR_UI_PORT=8084
PULSAR_HEALTH_ENDPOINT="http://localhost:${PULSAR_UI_PORT}/admin/v2/brokers/health"
PULSAR_FN_NAME="auction-aggregator"
PULSAR_FN_FILE="${ROOT_DIR}/functions/auction_totals_function.py"
PULSAR_FN_REMOTE="/tmp/auction_totals_function.py"
PULSAR_FN_CLASS="auction_totals_function.AuctionTotalsFunction"
PULSAR_SOURCE_TOPIC="persistent://public/default/auction-bids"
PULSAR_TARGET_TOPIC="persistent://public/default/auction-aggregates"
PULSAR_FN_CACHE_TTL_SECS="${PULSAR_FN_CACHE_TTL_SECS:-10}"
PULSAR_FN_PRUNE_INTERVAL="${PULSAR_FN_PRUNE_INTERVAL:-5}"
PULSAR_FN_MAX_PRUNE_PER_CYCLE="${PULSAR_FN_MAX_PRUNE_PER_CYCLE:-100}"
PULSAR_FN_USER_CONFIG=$(printf '{"target_topic":"%s","cache_ttl_secs":%s,"prune_interval":%s,"max_prune_per_cycle":%s}' "$PULSAR_TARGET_TOPIC" "$PULSAR_FN_CACHE_TTL_SECS" "$PULSAR_FN_PRUNE_INTERVAL" "$PULSAR_FN_MAX_PRUNE_PER_CYCLE")
PULSAR_COMPACTION_THRESHOLD_BYTES="${PULSAR_COMPACTION_THRESHOLD_BYTES:-1048576}"

if [[ ! -f "$PULSAR_FN_FILE" ]]; then
  echo "ERROR: Pulsar function source not found at $PULSAR_FN_FILE" >&2
  exit 1
fi

CURL_VERBOSE_FLAG="-v"
if [[ -n "${PINOT_CURL_VERBOSE:-}" ]]; then
  case "${PINOT_CURL_VERBOSE,,}" in
    0|false|no|off) CURL_VERBOSE_FLAG="" ;;
    1|true|yes|on) CURL_VERBOSE_FLAG="-v" ;;
    *) ;;  # keep default
  esac
fi

CURL_POST_FLAGS=(-fS)
if [[ -n "$CURL_VERBOSE_FLAG" ]]; then
  CURL_POST_FLAGS+=("$CURL_VERBOSE_FLAG")
fi

# --- Locate schema & table JSONs (prefer ./pinot/, fallback to ./ and ./config/) ---
find_first() {
  for p in "$@"; do
    if [[ -f "$p" ]]; then echo "$p"; return 0; fi
  done
  return 1
}

SCHEMA_PATH="$(find_first \
  "$ROOT_DIR/pinot/auctionSchema.json" \
  "$ROOT_DIR/auctionSchema.json" \
  "$ROOT_DIR/config/auctionSchema.json")" || {
  echo "ERROR: auctionSchema.json not found under: pinot/, ., or config/"; exit 1; }

TABLE_PATH="$(find_first \
  "$ROOT_DIR/pinot/auctionTableConfig.json" \
  "$ROOT_DIR/auctionTableConfig.json" \
  "$ROOT_DIR/config/auctionTableConfig.json")" || {
  echo "ERROR: auctionTableConfig.json not found under: pinot/, ., or config/"; exit 1; }

SESSION_SCHEMA_PATH=""
SESSION_TABLE_PATH=""
if SESSION_SCHEMA_PATH="$(find_first \
  "$ROOT_DIR/pinot/auctionSessionTotalsSchema.json" \
  "$ROOT_DIR/auctionSessionTotalsSchema.json" \
  "$ROOT_DIR/config/auctionSessionTotalsSchema.json")"; then
  if SESSION_TABLE_PATH="$(find_first \
    "$ROOT_DIR/pinot/auctionSessionTotalsTableConfig.json" \
    "$ROOT_DIR/auctionSessionTotalsTableConfig.json" \
    "$ROOT_DIR/config/auctionSessionTotalsTableConfig.json")"; then
    :
  else
    echo "WARN: Found session totals schema but not table config; skipping session totals registration." >&2
    SESSION_SCHEMA_PATH=""
  fi
else
  SESSION_SCHEMA_PATH=""
fi

echo "Using schema: $SCHEMA_PATH"
echo "Using table : $TABLE_PATH"
if [[ -n "$SESSION_SCHEMA_PATH" && -n "$SESSION_TABLE_PATH" ]]; then
  echo "Using session totals schema: $SESSION_SCHEMA_PATH"
  echo "Using session totals table : $SESSION_TABLE_PATH"
else
  echo "NOTE: Session totals schema/table not found; skipping session totals registration."
fi

echo "===> Cleaning old stack (and orphans/network/volumes)"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
# Defensive: remove a stray old pulsar container (outside compose) if it exists
docker rm -f pulsar >/dev/null 2>&1 || true

echo "===> Starting ZK and Pulsar"
# Use service names (not container_name)
docker compose up -d zookeeper pulsar-standalone

echo "===> Waiting for Pulsar & ZK to start..."
# Wait for ZK TCP (fallback to bash /dev/tcp if nc isn't present)
zk_ready=false
for i in {1..90}; do
  if (echo > /dev/tcp/127.0.0.1/2181) >/dev/null 2>&1 || nc -z 127.0.0.1 2181 >/dev/null 2>&1; then
    zk_ready=true
    break
  fi
  sleep 1
done
if [[ "$zk_ready" != true ]]; then
  echo "ERROR: ZooKeeper on localhost:2181 did not become ready" >&2
  exit 1
fi

pulsar_ready=false
for i in {1..60}; do
  if curl -fsS "${PULSAR_HEALTH_ENDPOINT}" >/dev/null 2>&1; then
    pulsar_ready=true
    break
  fi
  sleep 2
done
if [[ "$pulsar_ready" != true ]]; then
  echo "ERROR: Pulsar health endpoint did not become ready" >&2
  exit 1
fi

echo "===> Configuring Pulsar namespace & topics"
if ! PULSAR_TOPICS_CONFIG="${PULSAR_TOPICS_CONFIG:-$ROOT_DIR/config/pulsar_topics.yaml}" \
     python3 "$ROOT_DIR/scripts/pulsar_topics.sh"; then
  echo "ERROR: Failed to configure Pulsar topics" >&2
  exit 1
fi

function_deployed=false
for i in {1..3}; do
  echo "===> Deploying Pulsar function (${PULSAR_FN_NAME}) [attempt $i]"
  if ! docker cp "$PULSAR_FN_FILE" pulsar-standalone:"$PULSAR_FN_REMOTE" >/dev/null; then
    echo "WARN: docker cp failed" >&2
    sleep 5
    continue
  fi

  if ! docker exec pulsar-standalone bin/pulsar-admin functions delete \
    --tenant public --namespace default --name "$PULSAR_FN_NAME" >/dev/null 2>&1; then
    :
  fi

  if docker exec pulsar-standalone bin/pulsar-admin functions create \
      --tenant public \
      --namespace default \
      --name "$PULSAR_FN_NAME" \
      --py "$PULSAR_FN_REMOTE" \
      --classname "$PULSAR_FN_CLASS" \
      --inputs "$PULSAR_SOURCE_TOPIC" \
      --user-config "$PULSAR_FN_USER_CONFIG" \
      --parallelism 1 >/dev/null; then
    function_deployed=true
    echo "Pulsar function deployed."
    break
  fi

  echo "WARN: Failed to deploy Pulsar function; retrying in 10s..." >&2
  sleep 10
done

if [[ "$function_deployed" != true ]]; then
  echo "ERROR: Could not deploy Pulsar function after retries." >&2
  exit 1
fi

echo '===> Starting Pinot controller'
docker compose up -d pinot-controller >/dev/null

echo "===> Waiting for Pinot Controller TCP on :${PINOT_PORT_HOST}"
for i in {1..90}; do
  if (echo > /dev/tcp/${PINOT_HOST}/${PINOT_PORT_HOST}) >/dev/null 2>&1 || nc -z "${PINOT_HOST}" "${PINOT_PORT_HOST}" >/dev/null 2>&1; then break; fi
  sleep 1
done

echo "===> Waiting for Pinot Controller HTTP 200 on /health"
pinot_ready=false
for i in {1..60}; do
  code=$(curl -s -o /dev/null -w '%{http_code}' "${PINOT_BASE}/health" 2>/dev/null || true)
  if [[ "$code" == "200" ]]; then
    pinot_ready=true
    break
  fi
  sleep 2
done

if [[ "$pinot_ready" != true ]]; then
  echo "ERROR: Pinot controller health endpoint did not return 200" >&2
  exit 1
fi
echo "Pinot Controller is healthy."

echo "===> Starting Pinot broker"
docker compose up -d pinot-broker >/dev/null
echo "Waiting for Pinot broker to start"
sleep 5

echo "===> Starting Pinot server"
docker compose up -d pinot-server >/dev/null
echo "Waiting for Pinot server to register"
sleep 5

echo "===> Deleting existing Pinot table/schema if present"
curl -fsS -X DELETE "${PINOT_BASE}/tables/auction_poc?type=REALTIME" >/dev/null 2>&1 || true
curl -fsS -X DELETE "${PINOT_BASE}/schemas/auction_poc" >/dev/null 2>&1 || true
if [[ -n "$SESSION_SCHEMA_PATH" ]]; then
  curl -fsS -X DELETE "${PINOT_BASE}/tables/auction_session_totals?type=REALTIME" >/dev/null 2>&1 || true
  curl -fsS -X DELETE "${PINOT_BASE}/schemas/auction_session_totals" >/dev/null 2>&1 || true
fi

# --- IMPORTANT: Schema upload must be multipart: field name 'schema' ---
echo "===> Registering schema (multipart/form-data, field: schema)"
_tmp=$(mktemp)
success=false
for i in {1..10}; do
  if curl "${CURL_POST_FLAGS[@]}" -X POST \
    -H "accept: application/json" \
    -F "schema=@${SCHEMA_PATH};type=application/json" \
    "${PINOT_BASE}/schemas" >"${_tmp}" 2>&1; then
    success=true
    break
  fi
  sleep 10
done
if [[ "$success" != true ]]; then
  echo "ERROR: Failed to register schema after retries." >&2
  cat "${_tmp}" >&2
  rm -f "${_tmp}"
  exit 1
fi
rm -f "${_tmp}"
echo "Schema added."

# --- Table config is JSON body to /tables ---
echo "===> Registering table"
_tmp=$(mktemp)
success=false
for i in {1..10}; do
  if curl "${CURL_POST_FLAGS[@]}" -X POST \
    -H "Content-Type: application/json" \
    --data-binary "@${TABLE_PATH}" \
    "${PINOT_BASE}/tables" >"${_tmp}" 2>&1; then
    success=true
    break
  fi
  sleep 10
done
if [[ "$success" != true ]]; then
  echo "ERROR: Failed to register table after retries." >&2
  cat "${_tmp}" >&2
  rm -f "${_tmp}"
  exit 1
fi
rm -f "${_tmp}"
echo "Table added."

if [[ -n "$SESSION_SCHEMA_PATH" && -n "$SESSION_TABLE_PATH" ]]; then
  echo "===> Registering session totals schema"
  _tmp=$(mktemp)
  success=false
  for i in {1..10}; do
    if curl "${CURL_POST_FLAGS[@]}" -X POST \
      -H "accept: application/json" \
      -F "schema=@${SESSION_SCHEMA_PATH};type=application/json" \
      "${PINOT_BASE}/schemas" >"${_tmp}" 2>&1; then
      success=true
      break
    fi
    sleep 10
  done
  if [[ "$success" != true ]]; then
    echo "ERROR: Failed to register session totals schema after retries." >&2
    cat "${_tmp}" >&2
    rm -f "${_tmp}"
    exit 1
  fi
  rm -f "${_tmp}"
  echo "Session totals schema added."

  echo "===> Registering session totals table"
  _tmp=$(mktemp)
  success=false
  for i in {1..10}; do
    if curl "${CURL_POST_FLAGS[@]}" -X POST \
      -H "Content-Type: application/json" \
      --data-binary "@${SESSION_TABLE_PATH}" \
      "${PINOT_BASE}/tables" >"${_tmp}" 2>&1; then
      success=true
      break
    fi
    sleep 10
  done
  if [[ "$success" != true ]]; then
    echo "ERROR: Failed to register session totals table after retries." >&2
    cat "${_tmp}" >&2
    rm -f "${_tmp}"
    exit 1
  fi
  rm -f "${_tmp}"
  echo "Session totals table added."
fi

echo "===> Starting producer"
docker compose up -d --build producer >/dev/null
echo "Producer container is running (docker compose logs -f producer)"

echo
function_status=$(docker exec pulsar-standalone bin/pulsar-admin functions status \
  --tenant public --namespace default --name "$PULSAR_FN_NAME" 2>/dev/null || true)
if [[ -n "$function_status" ]]; then
  echo "Pulsar function status:"
  echo "$function_status"
else
  echo "WARN: Unable to fetch Pulsar function status." >&2
fi

echo "✅ POC is running (MINI mode)."
echo "Pulsar Admin (host):   http://localhost:${PULSAR_UI_PORT}"
echo "Pinot UI (host):       ${PINOT_BASE}"
echo "Try query (via broker on host:8099):"
echo "  curl -s -X POST 'http://localhost:8099/query/sql' -H 'Content-Type: application/json' -d '{\"sql\":\"SELECT COUNT(*) AS cnt, SUM(bidAmount) AS total_bid FROM auction_poc\"}'"
echo "Session totals update automatically via Pulsar function; query auction_session_totals for live totals."
echo
echo "To stop:  docker compose down -v --remove-orphans"
