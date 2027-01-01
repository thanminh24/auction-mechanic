# Live auction totals with Pulsar and Pinot

A demo of live data: a program sends auction bids, and a database shows the
current totals a moment later.

```
 producer ── bids ──> Pulsar ──> Pinot table auction_poc
                        │
                        └─> function: highest bid per product, sum per auction
                                │
                                └──> Pulsar ──> Pinot table auction_session_totals
```

Apache Pulsar carries the messages. A small Python function inside Pulsar keeps
the highest bid of each product and adds them up for each auction. Apache Pinot
stores both streams and answers SQL.

## Run

Needed: Docker with Compose v2, Python 3.11 with `pyyaml`, `curl` and `jq`.

```bash
pip install pyyaml
./scripts/install.sh      # starts everything and sends bids
./scripts/uninstall.sh    # removes everything again
```

Ask for the newest totals:

```bash
curl -s -X POST http://localhost:8099/query/sql \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT auctionId, totalBidAmount, updateTime FROM auction_session_totals ORDER BY updateTime DESC LIMIT 5"}' | jq
```

| Service | Address |
| --- | --- |
| Pinot page | http://localhost:9002 |
| Pinot SQL | http://localhost:8099 |
| Pulsar admin | http://localhost:8084 |
| Pulsar messages | `pulsar://localhost:6650` |

## Settings

| What | Setting | Default |
| --- | --- | --- |
| Wait between bids | `PRODUCER_SLEEP_SECS` | 0.05 s, 0.1 s in Compose |
| Lowest and highest bid | `BID_MIN`, `BID_MAX` | 10000 and 250000 |
| Auctions and products | `AUCTION_IDS`, `PRODUCT_IDS` | 1 to 10 |
| How long the function remembers a product | `AGG_CACHE_TTL_SECS` | 10 s |
| How long messages are kept | `config/pulsar_topics.yaml` | 10 minutes |
| How long Pinot keeps rows | `pinot/*TableConfig.json` | 10 minutes |

There are no passwords in this demo.

## What is where

| Folder | Content |
| --- | --- |
| `producer/` | Sends the bids |
| `functions/` | The function that adds them up |
| `pinot/` | Tables |
| `config/` | Pulsar topics |
| `scripts/` | Install, topics, uninstall |

## Known limits

- A proof of concept on one computer, without sign-in. It was not started again
  for this README; only the Compose file was checked.
- A product without a new bid for 10 seconds leaves the total. That is wanted
  here, but a real auction needs a fixed end.
- `scripts/pulsar_topics.sh` is a Python program despite its name. Run it
  directly, not with `bash`.
- Pinot uses the `latest` image, so a future version may need changes.
