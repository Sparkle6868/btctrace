"""Bounded market-feed diagnostics and second-level trade aggregates."""
from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass


LIQUIDATION_FEEDS = {
    "Binance": ("fstream", "dstream"),
    "Bybit": ("bybit_lin", "bybit_inv"),
    "OKX": ("okx",),
}


def liquidation_feeds(cfg: dict) -> dict[str, tuple[str, ...]]:
    source = cfg.get("source", {})
    return {venue: feeds for venue, feeds in LIQUIDATION_FEEDS.items()
            if source.get(f"{venue.lower()}_enabled", True)}


def trade_windows(tapes: dict, anchor: int, *, after: bool) -> dict:
    return {
        market: {
            seconds: tape.window(anchor, anchor + seconds) if after else tape.window(anchor - seconds, anchor)
            for seconds in (5, 15, 60)
        }
        for market, tape in tapes.items()
    }


class FeedHealth:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active: dict[str, float] = {}
        self._recent = deque()
        self._closed: list[tuple[str, float, float]] = []
        self._observations: dict[str, dict] = {}

    def ready(self, name: str, now: float | None = None) -> None:
        at = time.time() if now is None else now
        with self._lock:
            self._active.setdefault(name, at)

    def down(self, name: str, now: float | None = None) -> None:
        at = time.time() if now is None else now
        with self._lock:
            start = self._active.pop(name, None)
            if start is not None:
                interval = (name, start, max(at, start))
                self._closed.append(interval)
                self._recent.append(interval)
                while self._recent and self._recent[0][2] < at - 2 * 86400:
                    self._recent.popleft()

    def seen(self, name: str, received: float, event_ts: float | None = None, *, liquidation: bool = False) -> None:
        with self._lock:
            obs = self._observations.setdefault(name, {})
            obs["received_at"] = max(obs.get("received_at", received), received)
            if event_ts is not None:
                obs["event_ts"] = event_ts
            if liquidation:
                obs["last_liquidation_at"] = received

    def snapshot(self) -> dict:
        with self._lock:
            return {
                name: {**self._observations.get(name, {}), "connected_since": self._active.get(name)}
                for name in self._observations.keys() | self._active.keys()
            }

    def window_healthy(self, sources, start: float, end: float) -> bool:
        with self._lock:
            if end <= start or any(source not in self._active for source in sources):
                return False
            for source in sources:
                since = self._active[source]
                covered = max(0.0, end - max(start, since))
                if covered < 0.8 * (end - start):
                    covered += sum(max(0.0, min(stop, end) - max(begin, start))
                                   for feed, begin, stop in self._recent if feed == source)
                if covered < 0.8 * (end - start):
                    return False
            return True

    def complete_minutes(self, sources, first: int, stop: int, now: float) -> set[int]:
        with self._lock:
            intervals = [*self._recent, *((s, at, now) for s, at in self._active.items())]
        complete = set(range(first, stop))
        for source in sources:
            minutes = set()
            for feed, start, end in intervals:
                if feed == source:
                    minutes.update(range(max(first, math.ceil(start / 60)), min(stop, math.floor(end / 60))))
            complete.intersection_update(minutes)
        return complete

    def checkpoint(self, db, now: float) -> None:
        with self._lock:
            rows = self._closed + [(name, start, max(now, start)) for name, start in self._active.items()]
            if rows:
                db.save_feed_intervals(rows)
                self._closed.clear()


@dataclass(slots=True)
class _Second:
    first: float
    last: float
    low: float
    high: float
    buy: float = 0.0
    sell: float = 0.0
    count: int = 0


class TradeTape:
    """One instrument's continuous aggTrade observations, kept only in RAM."""

    def __init__(self) -> None:
        self._previous: deque[tuple[float, float, dict[int, _Second]]] = deque(maxlen=4)
        self._seconds: dict[int, _Second] = {}
        self._first_ts: float | None = None
        self._last_ts: float | None = None
        self._last_id: int | None = None

    def reset(self) -> None:
        if self._first_ts is not None and self._last_ts is not None:
            self._previous.append((self._first_ts, self._last_ts, self._seconds))
        self._seconds = {}
        self._first_ts = self._last_ts = self._last_id = None

    def add(self, msg: dict) -> float | None:
        if msg.get("s") != "BTCUSDT" or not isinstance(msg.get("m"), bool):
            return None
        try:
            ts, trade_id = int(msg["T"]) / 1000, int(msg["a"])
            price, qty = float(msg["p"]), float(msg["q"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return None
        if min(ts, price, qty) <= 0 or not math.isfinite(price * qty):
            return None
        if self._last_id is not None and trade_id <= self._last_id:
            return None
        if self._last_id is not None and (trade_id != self._last_id + 1 or ts < self._last_ts):
            self.reset()
        if self._first_ts is None:
            self._first_ts = ts
        if self._last_ts is None or int(ts) > int(self._last_ts):
            floor = int(ts) - 180
            for second in tuple(self._seconds):
                if second < floor:
                    del self._seconds[second]
        self._last_id, self._last_ts = trade_id, ts
        bucket = self._seconds.setdefault(int(ts), _Second(price, price, price, price))
        bucket.last = price
        bucket.low = min(bucket.low, price)
        bucket.high = max(bucket.high, price)
        if msg["m"]:
            bucket.sell += price * qty
        else:
            bucket.buy += price * qty
        bucket.count += 1
        return ts

    def window(self, start: int, end: int) -> dict:
        segments = [(self._first_ts, self._last_ts, self._seconds), *reversed(self._previous)]
        observed = next((data for first, last, data in segments
                         if first is not None and last is not None
                         and max(first, int(last) - 180) <= start and last >= end), None)
        result = {"start_ts": start, "end_ts": end, "complete": observed is not None}
        if observed is None:
            return result
        buckets = [observed[s] for s in range(start, end) if s in observed]
        buy, sell = sum(b.buy for b in buckets), sum(b.sell for b in buckets)
        move = (buckets[-1].last / buckets[0].first - 1) * 10_000 if buckets else None
        span = (max(b.high for b in buckets) / min(b.low for b in buckets) - 1) * 10_000 if buckets else None
        return {**result, "buy_usdt": buy, "sell_usdt": sell, "net_usdt": buy - sell,
                "imbalance": (buy - sell) / (buy + sell) if buy + sell else None,
                "move_bps": move, "range_bps": span, "count": sum(b.count for b in buckets)}
