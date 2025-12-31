# Auction POC — Pulsar 4.1.1 → Pinot Realtime Pipeline

This repository packages everything required to demonstrate a realtime bidding feed built on Apache Pulsar 4.1.1, a Python Pulsar Function, and Apache Pinot.

---
## 1. Repository Layout

```
.               
├── README.md                  # this document
├── config/
│   └── pulsar_topics.yaml     # declarative Pulsar namespace/topic policy
├── docker-compose.yaml        # Pulsar 4.1.1, ZooKeeper, Pinot, producer
├── functions/
│   └── auction_totals_function.py
├── pinot/
│   ├── auctionSchema.json
│   ├── auctionTableConfig.json
│   ├── auctionSessionTotalsSchema.json
│   └── auctionSessionTotalsTableConfig.json
├── producer/
│   ├── Dockerfile
│   └── producer.py
├── scripts/
    ├── install.sh             # full provisioning
    ├── pulsar_topics.sh       # Python helper applying pulsar_topics.yaml
    └── uninstall.sh           # teardown + cleanup

```

---
## 2. Architecture Overview

| Component | Container Image | Purpose | Notes |
|-----------|-----------------|---------|-------|
| Pulsar Standalone | `apachepulsar/pulsar:4.1.1` | Hosts raw topic `auction-bids`, aggregate topic `auction-aggregates`, and the Pulsar Function worker. | JVM heaps capped via `docker-compose.yaml`; namespace retention + TTL enforced via `config/pulsar_topics.yaml`. |
| ZooKeeper | `zookeeper:3.9.2` | Required by Pulsar standalone. | Heap reduced to 256 MiB. |
| Pulsar Function | Python file mounted into Pulsar | Maintains max bid per product, sums per‑auction totals, publishes to `auction-aggregates`. | TTL/pruning via env or user config. |
| Producer | Local Dockerfile (Python) | Streams JSON bids to `auction-bids`; message key `auctionId:productId` enables compaction. | Environment variables control ID range, bid bounds, pacing. |
| Pinot Controller | `apachepinot/pinot:latest` | Coordinates Pinot cluster (retention manager enabled every 10 s). | Exposes REST on host `9002`; retention frequency controlled via `docker-compose.yaml`. |
| Pinot Broker | `apachepinot/pinot:latest` | Serves queries on realtime tables. | Mapped to host `8099`. |
| Pinot Server | `apachepinot/pinot:latest` | Hosts realtime segments for raw bids and aggregates. | Flushes roughly every 5 minutes (~5 000 rows); retention drops sealed segments once they age past 10 minutes (≈15 minute total lifetime). |

### Data Flow

1. `producer.py` publishes bids with a deterministic partition key.
2. `AuctionTotalsFunction` consumes `auction-bids`, maintains per-product maxima with TTL, emits per-auction totals to `auction-aggregates`.
3. Pinot `auction_poc` realtime table ingests raw bids with `readCompacted=true` to minimize duplicates.
4. Pinot `auction_session_totals` table consumes aggregates with partial upsert (`OVERWRITE` total, `MAX` `updateTime`).

---
## 3. Configuration Reference

### 3.1 Pulsar Namespace & Topics (`config/pulsar_topics.yaml`)

```
namespace:
  name: public/default
  retention:
    time: 10m
    size: -1
  message_ttl_seconds: 600

topics:
  - name: persistent://public/default/auction-bids
    retention:
      time: 10m
      size: -1
    compaction_threshold: 1048576
    compact_on_boot: true
  - name: persistent://public/default/auction-aggregates
    retention:
      time: 10m
      size: -1
```

* `scripts/pulsar_topics.sh` (Python + PyYAML) applies this file via `pulsar-admin`; the helper is idempotent and safe to rerun.
* Standalone Pulsar enforces namespace-level policies; with the sample config you still get compaction on the raw topic while leaving retention/TTL at the broader 10-minute window.
* To add topics or adjust policies, edit the YAML (or point `PULSAR_TOPICS_CONFIG` at another file) and rerun `scripts/pulsar_topics.sh` or `./scripts/install.sh`.

### 3.2 Environment Variables

| Scope | Variable | Default | Description |
|-------|----------|---------|-------------|
| Pulsar namespace/Topics | `PULSAR_TOPICS_CONFIG` | `config/pulsar_topics.yaml` | Alternate path to the declarative policy file (used by `scripts/pulsar_topics.sh`). |
| Pulsar Function | `AGG_CACHE_TTL_SECS` | 10 | Cache TTL (seconds) for per `(auctionId, productId)` maxima. |
|  | `AGG_PRUNE_INTERVAL` | 5 | Message cadence for forced prune cycles. |
|  | `AGG_MAX_PRUNE_PER_CYCLE` | 100 | Entries removed per prune pass. |
|  | `AGG_TARGET_TOPIC` | `persistent://public/default/auction-aggregates` | Override aggregate topic. |
| Producer | `PULSAR_SERVICE_URL` | `pulsar://pulsar-standalone:6650` | Pulsar broker URL. |
|  | `PULSAR_TOPIC` | `persistent://public/default/auction-bids` | Target topic for bids. |
|  | `PRODUCER_SLEEP_SECS` | `0.05` | Delay between published bids (overridden to `0.1` in `docker-compose.yaml` for high-churn retention testing). |
|  | `AUCTION_IDS`, `PRODUCT_IDS` | generated ranges (1–10) | Control ID space. |
|  | `BID_MIN` / `BID_MAX` | 10000 / 250000 | Bid value range. |

### 3.3 Docker Compose Memory Caps

| Service | Variable | Value |
|---------|----------|-------|
| Pulsar broker/bookie | `PULSAR_MEM` | `-Xms768m -Xmx1024m -XX:MaxDirectMemorySize=768m` |
| Pulsar bookie | `BOOKIE_MEM` | `-Xms256m -Xmx512m -XX:MaxDirectMemorySize=256m` |
| Pulsar Functions Worker | `PULSAR_PREFIX_functionsWorkerJvmOptions` | `-Xms256m -Xmx384m -XX:MaxDirectMemorySize=256m` |
| ZooKeeper | `ZOO_HEAP_SIZE` | `256m` |

**Exposed Ports**

| Service | Host | Container | Purpose |
|---------|------|-----------|---------|
| Pulsar admin REST | 8084 | 8080 | Pulsar health + admin |
| Pulsar broker | 6650 | 6650 | Pulsar binary protocol used by producer & function |
| Pinot controller REST | 9002 | 9000 | Schema/table management + UI |
| Pinot broker SQL | 8099 | 8000 | SQL query endpoint |
| Pinot server admin | 7500 | 7500 | Pinot server admin API |
| Pinot server query | 8098 | 8098 | Server gRPC/query service |
Controller retention frequency is set to 10 seconds (`-Dcontroller.retention.frequencyInSeconds=10`) so the retention manager constantly prunes sealed segments that age past the configured window.

### 3.4 Component Notes

- **Producer (`producer/producer.py`)**
  - Publishes JSON with fields `auctionId`, `productId`, `bidAmount`, `bidTime`.
  - Message key format `${auctionId}:${productId}` guarantees Pulsar compaction keeps one record per product/auction pair in the backlog.
  - Bid progression is monotonic per product using an in-memory tracker; override bid ranges and ID pools via env vars.
- **Pulsar Function (`AuctionTotalsFunction`)**
  - Loads runtime overrides for TTL/prune cadence through function user config (propagated from `scripts/install.sh`).
  - Maintains per-product maxima (`_max_by_product`) and per-auction sums (`_sum_by_auction`).
  - `_maybe_prune` ensures caches stay bounded; pruning publishes updated totals when entries expire.
- **Pinot raw table (`pinot/auctionTableConfig.json`)**
  - Realtime ingestion from Pulsar with `readCompacted=true`; segments roll every ~5 minutes and retention keeps sealed data for an additional 10 minutes (~15 minute lifetime). The controller retention manager/validation loops run every 10 seconds.
  - Adds derived column `bidAt` via `DATETIME_CONVERT`.
- **Pinot aggregate table (`pinot/auctionSessionTotalsTableConfig.json`)**
  - Partial upsert on `auctionId` with `OVERWRITE` for totals and `MAX` for `updateTime`.
  - Retention window aligned to the raw table (10 minutes); sealed segments aged past the limit are removed automatically.

---
## 4. Prerequisites

- Docker Engine with Compose v2 (`docker compose`).
- Python 3.11+ with PyYAML (used by `scripts/pulsar_topics.sh` and optional tooling).
  ```bash
  python -m pip install --upgrade pip
  pip install pyyaml
  ```
- `curl` and `jq` for REST inspection.

---
## 5. Provisioning & Teardown

### 5.1 Deploy the stack
```bash
./scripts/install.sh
```
The script performs:
1. Cleans any previous containers/networks.
2. Starts ZooKeeper and Pulsar 4.1.1 and waits for health.
3. Applies namespace/topic policies via `scripts/pulsar_topics.sh` (reads `config/pulsar_topics.yaml`) and triggers a compaction pass for the raw topic.
4. Deploys/updates the Pulsar Function.
5. Starts the Pinot controller, broker, and server, loads schemas/table configs, and relies on the controller retention manager (`controller.retention.frequencyInSeconds=10`) to drop sealed segments once they age past the configured window.
6. Launches the bid producer container.
7. Prints Pulsar Function status and endpoint details.

### 5.2 Teardown
```bash
./scripts/uninstall.sh
```
Removes the Pulsar Function, deletes Pinot schemas/tables, tears down Docker resources, and performs defensive cleanup.

---
## 6. Validation Checklist

Run these after `install.sh` completes:

```bash
# Confirm compaction threshold
docker exec pulsar-standalone \
  bin/pulsar-admin topics get-compaction-threshold \
  persistent://public/default/auction-bids

# Confirm namespace retention/TTL
docker exec pulsar-standalone \
  bin/pulsar-admin namespaces get-retention public/default
docker exec pulsar-standalone \
  bin/pulsar-admin namespaces get-message-ttl public/default

# Confirm Pulsar version
docker exec pulsar-standalone bin/pulsar-admin brokers version

# Pulsar Function metrics
docker exec pulsar-standalone \
  bin/pulsar-admin functions stats \
  --tenant public --namespace default --name auction-aggregator | jq

# Pinot raw table (latest view)
curl -s -X POST 'http://localhost:8099/query/sql' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT auctionId, productId, COUNT(*) AS rowCount FROM auction_poc GROUP BY auctionId, productId HAVING COUNT(*) > 1"}' | jq

# Pinot aggregates snapshot
curl -s -X POST 'http://localhost:8099/query/sql' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT auctionId, totalBidAmount, updateTime FROM auction_session_totals ORDER BY updateTime DESC LIMIT 5"}' | jq
```

**Expected:**
- Compaction threshold returns `1048576`.
- Namespace retention shows `retentionTimeInMinutes=10`, size `-1`; TTL returns `600`.
- `pulsar-admin brokers version` prints `4.1.1`.
- Function stats show increasing `receivedTotal` with zero system exceptions.
- Pinot raw table duplicate check is empty immediately after compaction; duplicates accrue only until the next compaction.
- Aggregate table reflects current totals.

---
## 7. Operations & Troubleshooting

| Area | Guidance |
|------|----------|
| Latest-only refresh | Run `docker exec pulsar-standalone bin/pulsar-admin topics compact persistent://public/default/auction-bids` before resetting Pinot to ensure the consumer starts from a compacted backlog. |
| Function health | `docker exec pulsar-standalone bin/pulsar-admin functions getstatus --tenant public --namespace default --name auction-aggregator`. Restart via `scripts/install.sh` if needed. |
| Retention verification | After ~10–15 minutes, check `curl -s http://localhost:9002/tables/auction_poc/segments | jq` to confirm sealed segments older than the window drop (controller retention runs every 5 minutes). |
| Memory | `docker stats pulsar-standalone` should read ~1 GiB RSS. Adjust JVM env vars in `docker-compose.yaml` for higher throughput. |
| Adding topics | Extend `config/pulsar_topics.yaml` and rerun `scripts/pulsar_topics.sh` or `install.sh`. The helper is idempotent. |
| Pinot retries | Table/schema registration retries quietly; failures emit the captured curl output. |
| Cleanup | Always run `./scripts/uninstall.sh` when finished to release resources. |

---
## 8. Maintenance Notes

- Pulsar standalone still ignores per-topic retention; the namespace policy enforces the 10-minute window, and compaction protects the raw backlog.
- Topic policies are declarative. Keep `config/pulsar_topics.yaml` in version control and review changes via PR.
- `scripts/pulsar_topics.sh` is Python—ensure PyYAML is available in any automation environment.
- Pinot configs retain raw bids for 10 min and aggregates for 10 min; the controller retention manager (running every 5 minutes) drops sealed segments as soon as they exceed the window.
- Pinot realtime retention is controlled via `segmentsConfig.retentionTime*` in `pinot/auctionTableConfig.json` and `pinot/auctionSessionTotalsTableConfig.json`; adjust the unit/value pair and rerun `./scripts/install.sh` to apply a new window.

---
## 9. Useful Commands

```bash
# Tail producer logs
docker compose logs -f producer

# Inspect Pulsar topics
docker exec pulsar-standalone bin/pulsar-admin topics stats persistent://public/default/auction-bids

# Inspect Pinot table configs
curl -s http://localhost:9002/tables/auction_poc | jq

# Stop producer only
docker compose stop producer
```

---
## 10. References

- Pulsar 4.1.1 Release Notes: https://pulsar.apache.org
- Pulsar Topic Compaction: https://pulsar.apache.org/docs/next/concepts-messaging/#compaction
- Pulsar Functions (Python): https://pulsar.apache.org/docs/next/functions-overview/
- Pinot Streaming Ingestion (Pulsar): https://docs.pinot.apache.org/users/stream-ingestion/pulsar
- Pinot Upsert Guide: https://docs.pinot.apache.org/users/user-guide/upsert-in-pinot

---
