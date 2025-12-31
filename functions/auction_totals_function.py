"""Pulsar Function that maintains per-auction total of max bids."""

from __future__ import annotations

import json
import os
import time
from collections import defaultdict, deque
from typing import Deque, Dict, Tuple


def _target_topic_from_context(context) -> str:
    cfg_attr = getattr(context, "user_config", {})
    if callable(cfg_attr):
        user_cfg = cfg_attr() or {}
    else:
        user_cfg = cfg_attr or {}
    return user_cfg.get(
        "target_topic",
        os.getenv("AGG_TARGET_TOPIC", "persistent://public/default/auction-aggregates"),
    )


class AuctionTotalsFunction:
    """Keeps per-product maxima and emits auction totals when bids increase."""

    def __init__(self) -> None:
        self._target_topic: str | None = None
        self._max_by_product: Dict[Tuple[int, int], float] = {}
        self._sum_by_auction: Dict[int, float] = defaultdict(float)
        self._last_updated: Dict[Tuple[int, int], int] = {}
        self._prune_queue: Deque[tuple[int, Tuple[int, int]]] = deque()
        self._message_count = 0
        self._config_loaded = False
        self._ttl_ms = max(0, int(os.getenv("AGG_CACHE_TTL_SECS", "10"))) * 1000
        self._prune_interval = max(1, int(os.getenv("AGG_PRUNE_INTERVAL", "5")))
        self._max_prune_per_cycle = max(1, int(os.getenv("AGG_MAX_PRUNE_PER_CYCLE", "100")))

    def _ensure_target_topic(self, context) -> str:
        if self._target_topic is None:
            self._target_topic = _target_topic_from_context(context)
        return self._target_topic

    def _load_runtime_config(self, context) -> None:
        if self._config_loaded:
            return
        cfg_attr = getattr(context, "user_config", {})
        if callable(cfg_attr):
            user_cfg = cfg_attr() or {}
        else:
            user_cfg = cfg_attr or {}
        ttl_secs = user_cfg.get("cache_ttl_secs")
        if ttl_secs is not None:
            try:
                self._ttl_ms = int(ttl_secs) * 1000
            except ValueError:
                pass
        prune_interval = user_cfg.get("prune_interval")
        if prune_interval is not None:
            try:
                self._prune_interval = max(1, int(prune_interval))
            except ValueError:
                pass
        max_prune = user_cfg.get("max_prune_per_cycle")
        if max_prune is not None:
            try:
                self._max_prune_per_cycle = max(1, int(max_prune))
            except ValueError:
                pass
        self._config_loaded = True

    def _prune_expired(self, now_ms: int, context, logger) -> int:
        if self._ttl_ms <= 0:
            return 0
        cutoff = now_ms - self._ttl_ms
        pruned = 0
        updates: Dict[int, float] = {}
        while self._prune_queue and pruned < self._max_prune_per_cycle:
            ts, key = self._prune_queue[0]
            if ts > cutoff:
                break
            self._prune_queue.popleft()
            last_ts = self._last_updated.get(key)
            if last_ts is None or last_ts > cutoff:
                continue
            previous_max = self._max_by_product.pop(key, None)
            self._last_updated.pop(key, None)
            if previous_max is None:
                continue
            auction_id, _ = key
            current_sum = self._sum_by_auction.get(auction_id, 0.0)
            new_sum = current_sum - previous_max
            if new_sum <= 1e-6:
                self._sum_by_auction.pop(auction_id, None)
                new_sum = 0.0
            else:
                self._sum_by_auction[auction_id] = new_sum
            updates[auction_id] = new_sum
            pruned += 1
        if pruned:
            target_topic = self._ensure_target_topic(context)
            for auction_id, new_sum in updates.items():
                payload = {
                    "auctionId": auction_id,
                    "totalBidAmount": round(new_sum, 2),
                    "updateTime": now_ms,
                }
                context.publish(
                    target_topic,
                    json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                )
            logger.debug(
                "Pruned %s expired keys; cache_size=%s",
                pruned,
                len(self._max_by_product),
            )
        return pruned

    def _maybe_prune(self, now_ms: int, context, logger) -> None:
        if self._ttl_ms <= 0 or not self._prune_queue:
            return
        cutoff = now_ms - self._ttl_ms
        has_expired = self._prune_queue[0][0] <= cutoff
        if not has_expired and (self._message_count % self._prune_interval != 0):
            return

        while True:
            pruned = self._prune_expired(now_ms, context, logger)
            if pruned == 0:
                break
            if not self._prune_queue:
                break
            if self._prune_queue[0][0] > cutoff:
                break

    def process(self, input_message: object, context) -> None:
        logger = context.get_logger()

        try:
            if isinstance(input_message, bytes):
                raw = input_message.decode("utf-8")
            else:
                raw = str(input_message)
            payload = json.loads(raw)
            auction_id = int(payload["auctionId"])
            product_id = int(payload["productId"])
            bid_amount = float(payload["bidAmount"])
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            logger.warn("Skipping malformed message: %s", exc)
            return None

        self._load_runtime_config(context)

        now_ms = int(time.time() * 1000)
        key = (auction_id, product_id)
        previous_max = self._max_by_product.get(key, 0.0)
        self._message_count += 1

        if bid_amount <= previous_max:
            self._last_updated[key] = now_ms
            self._prune_queue.append((now_ms, key))
            self._maybe_prune(now_ms, context, logger)
            return None

        self._max_by_product[key] = bid_amount
        self._last_updated[key] = now_ms
        self._prune_queue.append((now_ms, key))

        new_sum = (
            self._sum_by_auction.get(auction_id, 0.0)
            - previous_max
            + bid_amount
        )
        self._sum_by_auction[auction_id] = new_sum

        target_topic = self._ensure_target_topic(context)
        aggregate_payload = {
            "auctionId": auction_id,
            "totalBidAmount": round(new_sum, 2),
            "updateTime": now_ms,
        }
        context.publish(
            target_topic,
            json.dumps(aggregate_payload, separators=(",", ":")).encode("utf-8"),
        )
        logger.debug("Published aggregate %s", aggregate_payload)
        self._maybe_prune(now_ms, context, logger)
        return None
