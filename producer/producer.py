import json
import logging
import os
import random
import signal
import sys
import time
from typing import Sequence

import pulsar


LOG_LEVEL = os.getenv("PRODUCER_LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)


def _float_from_env(name: str, default: str, *, min_value: float | None = None) -> float:
    raw = os.getenv(name, default)
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a floating point number") from exc
    if min_value is not None and value < min_value:
        raise ValueError(f"{name} must be >= {min_value}")
    return value


SERVICE_URL = os.getenv("PULSAR_SERVICE_URL", "pulsar://pulsar-standalone:6650")
TOPIC = os.getenv("PULSAR_TOPIC", "persistent://public/default/auction-bids")
SLEEP_SECS = _float_from_env("PRODUCER_SLEEP_SECS", "0.05", min_value=0.0)
REPORT_INTERVAL_SECS = _float_from_env("PRODUCER_REPORT_INTERVAL_SECS", "5", min_value=0.0)
BID_MIN = float(os.getenv("BID_MIN", "10000"))
BID_MAX = float(os.getenv("BID_MAX", "250000"))
MIN_INCREMENT = _float_from_env("BID_INCREMENT_MIN", "1", min_value=0.01)
MAX_INCREMENT = _float_from_env("BID_INCREMENT_MAX", "20000", min_value=0.01)
if MAX_INCREMENT < MIN_INCREMENT:
    raise ValueError("BID_INCREMENT_MAX must be >= BID_INCREMENT_MIN")

_shutdown = False


def _parse_ints(env: str | None, fallback: Sequence[int]) -> Sequence[int]:
    if not env:
        return tuple(fallback)
    values: list[int] = []
    for item in env.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            values.append(int(item))
        except ValueError as exc:
            raise ValueError("Expected comma separated integers") from exc
    return tuple(values or fallback)


def _ids_from_range(min_env: str, max_env: str, default_min: int, default_max: int) -> tuple[int, ...]:
    vmin = int(os.getenv(min_env, str(default_min)))
    vmax = int(os.getenv(max_env, str(default_max)))
    if vmax < vmin:
        vmin, vmax = vmax, vmin
    return tuple(range(vmin, vmax + 1))


_product_ids_env = os.getenv("PRODUCT_IDS")
_auction_ids_env = os.getenv("AUCTION_IDS")
if _product_ids_env:
    PRODUCT_IDS = tuple(_parse_ints(_product_ids_env, (1, 2, 3)))
else:
    PRODUCT_IDS = _ids_from_range("PRODUCT_ID_MIN", "PRODUCT_ID_MAX", 1, 10)

if _auction_ids_env:
    AUCTION_IDS = tuple(_parse_ints(_auction_ids_env, (1, 2, 3)))
else:
    AUCTION_IDS = _ids_from_range("AUCTION_ID_MIN", "AUCTION_ID_MAX", 1, 10)


class AuctionTracker:
    """Maintains monotonic bid growth per (auctionId, productId)."""

    def __init__(self) -> None:
        self._max_by_key: dict[tuple[int, int], float] = {}

    def next_bid(self, auction_id: int, product_id: int) -> float:
        key = (auction_id, product_id)
        previous = self._max_by_key.get(key)

        if previous is None:
            bid_amount = round(random.uniform(BID_MIN, BID_MAX), 2)
        else:
            available_headroom = max(BID_MAX - previous, MIN_INCREMENT)
            increment = random.uniform(MIN_INCREMENT, min(MAX_INCREMENT, available_headroom))
            bid_amount = round(min(previous + increment, BID_MAX), 2)
            if bid_amount <= previous:
                bid_amount = round(min(previous + max(MIN_INCREMENT, 0.01), BID_MAX), 2)

        self._max_by_key[key] = bid_amount
        return bid_amount


def _install_signal_handlers() -> None:
    def _handle(signum, _frame):
        global _shutdown
        logging.info("Received signal %s, shutting down", signum)
        _shutdown = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _handle)


def _build_bid(tracker: AuctionTracker, auction_id: int, product_id: int) -> dict[str, object]:
    bid_amount = tracker.next_bid(auction_id, product_id)
    bid_time = int(time.time() * 1000)
    return {
        "auctionId": auction_id,
        "productId": product_id,
        "bidAmount": bid_amount,
        "bidTime": bid_time,
    }


def _log_window(window_sent: int, window_start: float, total_sent: int) -> tuple[int, float]:
    if REPORT_INTERVAL_SECS <= 0 or window_sent == 0:
        return 0, time.perf_counter()

    now = time.perf_counter()
    elapsed = now - window_start
    if elapsed <= 0:
        return 0, now

    rate = window_sent / elapsed
    logging.info(
        "Sent %s bids in %.2fs (%.2f msg/s); total=%s",
        window_sent,
        elapsed,
        rate,
        total_sent,
    )
    return 0, now


def _send_bids(client: pulsar.Client) -> None:
    producer = client.create_producer(
        TOPIC,
        properties={"producer-name": "auction-producer"},
        block_if_queue_full=True,
        compression_type=pulsar.CompressionType.LZ4,
    )
    report_label = "off" if REPORT_INTERVAL_SECS == 0 else f"{REPORT_INTERVAL_SECS:.3f}s"
    logging.info(
        "Producer config: topic=%s, auctions=%s, products=%s, sleep=%.3fs, report_interval=%s",
        TOPIC,
        AUCTION_IDS,
        PRODUCT_IDS,
        SLEEP_SECS,
        report_label,
    )

    total_sent = 0
    window_sent = 0
    window_start = time.perf_counter()
    tracker = AuctionTracker()
    try:
        logging.info("Producer connected to %s", TOPIC)
        while not _shutdown:
            auction_id = random.choice(AUCTION_IDS)
            product_id = random.choice(PRODUCT_IDS)
            record = _build_bid(tracker, auction_id, product_id)
            payload = json.dumps(record, separators=(",", ":")).encode("utf-8")
            partition_key = f"{record['auctionId']}:{record['productId']}"
            producer.send(payload, partition_key=partition_key)
            logging.debug("Sent bid %s", record)
            total_sent += 1
            window_sent += 1

            if REPORT_INTERVAL_SECS > 0:
                elapsed = time.perf_counter() - window_start
                if elapsed >= REPORT_INTERVAL_SECS:
                    window_sent, window_start = _log_window(window_sent, window_start, total_sent)

            if SLEEP_SECS > 0:
                time.sleep(SLEEP_SECS)

        if window_sent:
            _log_window(window_sent, window_start, total_sent)
    finally:
        logging.info("Closing producer")
        producer.flush()
        producer.close()


def main() -> int:
    _install_signal_handlers()
    backoff = 1
    while not _shutdown:
        try:
            client = pulsar.Client(
                SERVICE_URL,
                operation_timeout_seconds=30,
                connection_timeout_ms=30000,
                io_threads=1,
                message_listener_threads=1,
            )
            try:
                _send_bids(client)
            finally:
                client.close()
            backoff = 1
        except Exception as exc:  # noqa: BLE001
            if _shutdown:
                break
            logging.exception("Producer error; retrying in %s seconds", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
    logging.info("Producer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
