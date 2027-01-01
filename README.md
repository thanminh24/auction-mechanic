# Live auction totals with Pulsar and Pinot

A demo of live data. A program sends auction bids without stopping, and a database shows the current total of each auction a moment later. Apache Pulsar carries the messages, a small Python function inside Pulsar keeps the highest bid of each product and adds them up, and Apache Pinot stores both streams and answers SQL.

![Bids flow through Pulsar into Pinot tables](figures/overview.png)

## 1. Install

Needed: Docker with Compose v2, Python 3.11 with `pyyaml`, `curl` and `jq`.

```bash
git clone https://github.com/thanminh24/auction-mechanic.git
cd auction-mechanic
pip install pyyaml
```

## 2. Run

```bash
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

## 3. Settings

| What | Setting | Default |
| --- | --- | --- |
| Wait between bids | `PRODUCER_SLEEP_SECS` | 0.05 s, 0.1 s in Compose |
| Lowest and highest bid | `BID_MIN`, `BID_MAX` | 10000 and 250000 |
| Auctions and products | `AUCTION_IDS`, `PRODUCT_IDS` | 1 to 10 |
| How long the function remembers a product | `AGG_CACHE_TTL_SECS` | 10 s |
| How long messages are kept | `config/pulsar_topics.yaml` | 10 minutes |
| How long Pinot keeps rows | `pinot/*TableConfig.json` | 10 minutes |

There are no passwords in this demo.

## 4. Code layout

```text
producer/    sends the bids
functions/   the function that adds them up
pinot/       tables
config/      Pulsar topics
scripts/     install, topics, uninstall
```

## Known limits

- A proof of concept on one computer, without sign-in. It was not started again
  for this README; only the Compose file was checked.
- A product without a new bid for 10 seconds leaves the total. That is wanted
  here, but a real auction needs a fixed end.
- `scripts/pulsar_topics.sh` is a Python program despite its name. Run it
  directly, not with `bash`.
- Pinot uses the `latest` image, so a future version may need changes.

## License

[MIT](LICENSE)
