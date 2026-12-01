"""btctrace - 多交易所 BTC 采集层（Binance + Bybit + OKX + Coinbase）与防 IP 被 Ban 安全网。"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime

from config import is_btc_symbol, is_coin_m, market_of
from database import Database
from market_feeds import FeedHealth, TradeTape

log = logging.getLogger("btctrace")
LIQUIDATION_CLOCK_SKEW_SECONDS = 5.0


def _liquidation_timestamp(raw: object) -> float:
    """Convert an exchange timestamp in ms, retaining 0 for a missing or invalid value."""
    try:
        ts = float(str(raw)) / 1000.0
    except (TypeError, ValueError):
        return 0.0
    return ts if math.isfinite(ts) and ts > 0 else 0.0


def liquidation_time_issue(ts: float, arrival: float, max_age: float) -> str | None:
    if not math.isfinite(ts) or ts <= 0:
        return "missing_event_time"
    if ts - arrival > LIQUIDATION_CLOCK_SKEW_SECONDS:
        return "future_event_time"
    if arrival - ts > max_age:
        return "stale_event_time"
    return None


# --------------------------------------------------------------------------
# 数据模型与解析（Binance / Bybit / OKX）
# --------------------------------------------------------------------------
@dataclass(slots=True)
class Liq:
    ts: float         # 交易所事件时间（unix 秒）
    arrival: float    # 本机接收时间（滑动窗口用）
    symbol: str
    market: str       # USDT | USDC | COINM
    side: str         # LONG = 多单被强平 | SHORT = 空单被强平
    price: float
    qty_btc: float
    notional_usd: float
    exchange: str = "binance"  # binance | bybit | okx

    @property
    def window_ts(self) -> float:
        # Keep a few seconds of exchange clock skew without counting a future second.
        return min(self.ts, self.arrival)

    def row(self) -> tuple:
        return (
            self.ts,
            self.symbol,
            self.market,
            self.side,
            self.price,
            self.qty_btc,
            self.notional_usd,
            self.exchange,
            self.arrival,
        )


@dataclass(slots=True)
class Bar1m:
    minute_idx: int   # open_ms // 60000（对齐整分）
    open: float
    high: float
    low: float
    close: float
    vol_usd: float
    taker_buy_usd: float
    delta_usd: float  # 2 * taker_buy_usd - vol_usd
    closed: bool = True
    received_at: float | None = None


def parse_btc_force_order(msg: dict) -> Liq | None:
    """解析 Binance forceOrder 推送，仅保留 BTC 合约，正确换算币本位($100/张)与 U 本位。"""
    if not isinstance(msg, dict) or msg.get("e") != "forceOrder":
        return None
    o = msg.get("o")
    if not isinstance(o, dict):
        return None
    sym = str(o.get("s") or "").upper()
    if not is_btc_symbol(sym):
        return None

    price = float(o.get("ap") or 0) or float(o.get("p") or 0)
    raw_qty = float(o.get("z") or 0) or float(o.get("q") or 0)
    if price <= 0 or raw_qty <= 0:
        return None

    if is_coin_m(sym):
        notional_usd = raw_qty * 100.0
        qty_btc = notional_usd / price
    else:
        qty_btc = raw_qty
        notional_usd = price * raw_qty

    if notional_usd <= 0:
        return None

    now = time.time()
    ts = _liquidation_timestamp(o.get("T"))
    side = "LONG" if o.get("S") == "SELL" else "SHORT"
    return Liq(ts, now, sym, market_of(sym), side, price, qty_btc, notional_usd, "binance")


def parse_bybit_liquidations(msg: dict) -> list[Liq]:
    """解析 Bybit V5 allLiquidation 推送。
    注意：Bybit 的 S='Buy' 表示多头仓位被强平（LONG），S='Sell' 表示空头仓位被强平（SHORT）；
    反向合约 BTCUSD 单位为 $1/张，正向合约 BTCUSDT/BTCUSDC 单位为 BTC。
    """
    if not isinstance(msg, dict):
        return []
    topic = str(msg.get("topic") or "")
    if not topic.startswith("allLiquidation."):
        return []
    raw_data = msg.get("data")
    if isinstance(raw_data, dict):
        items = [raw_data]
    elif isinstance(raw_data, list):
        items = raw_data
    else:
        return []

    now = time.time()
    out: list[Liq] = []
    for d in items:
        if not isinstance(d, dict):
            continue
        sym = str(d.get("s") or "").upper()
        if not is_btc_symbol(sym):
            continue
        price = float(d.get("p") or 0)
        size = float(d.get("v") or 0)
        if price <= 0 or size <= 0:
            continue
        raw_s = str(d.get("S") or "")
        if raw_s == "Buy":
            side = "LONG"
        elif raw_s == "Sell":
            side = "SHORT"
        else:
            continue

        if sym == "BTCUSD" or sym.startswith("BTCUSD_"):
            market = "COINM"
            notional_usd = size
            qty_btc = size / price
        else:
            market = "USDC" if sym.startswith("BTCUSDC") else "USDT"
            qty_btc = size
            notional_usd = size * price

        if notional_usd <= 0:
            continue
        ts = _liquidation_timestamp(d.get("T"))
        out.append(Liq(ts, now, sym, market, side, price, qty_btc, notional_usd, "bybit"))
    return out


def parse_okx_liquidations(msg: dict) -> list[Liq]:
    """解析 OKX V5 liquidation-orders 推送。
    面值：BTC-USD-SWAP 为 $100/张；BTC-USDT-SWAP 与 BTC-USDC-SWAP 为 0.01 BTC/张。
    """
    if not isinstance(msg, dict):
        return []
    arg = msg.get("arg")
    if not isinstance(arg, dict) or arg.get("channel") != "liquidation-orders":
        return []
    data = msg.get("data")
    if not isinstance(data, list):
        return []

    now = time.time()
    out: list[Liq] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        inst_id = str(item.get("instId") or "").upper()
        if inst_id not in ("BTC-USDT-SWAP", "BTC-USDC-SWAP", "BTC-USD-SWAP"):
            continue
        details = item.get("details")
        if not isinstance(details, list):
            continue
        for det in details:
            if not isinstance(det, dict):
                continue
            price = float(det.get("bkPx") or 0)
            sz = float(det.get("sz") or 0)
            if price <= 0 or sz <= 0:
                continue
            pos_side = str(det.get("posSide") or "").lower()
            order_side = str(det.get("side") or "").lower()
            if pos_side == "long":
                side = "LONG"
            elif pos_side == "short":
                side = "SHORT"
            elif order_side == "sell":
                side = "LONG"
            elif order_side == "buy":
                side = "SHORT"
            else:
                continue

            if inst_id == "BTC-USD-SWAP":
                market = "COINM"
                notional_usd = sz * 100.0
                qty_btc = notional_usd / price
            else:
                market = "USDC" if "USDC" in inst_id else "USDT"
                qty_btc = sz * 0.01
                notional_usd = qty_btc * price

            if notional_usd <= 0:
                continue
            ts = _liquidation_timestamp(det.get("ts"))
            out.append(Liq(ts, now, inst_id, market, side, price, qty_btc, notional_usd, "okx"))
    return out


def parse_kline_ws(msg: dict, forced_venue: str | None = None) -> tuple[str, Bar1m] | None:
    """解析 Binance @kline_1m WS 消息；自动按现货/U本位(q/Q)与币本位(v/V*100)换算成 USD。"""
    if not isinstance(msg, dict) or msg.get("e") != "kline":
        return None
    k = msg.get("k")
    if not isinstance(k, dict):
        return None
    sym = str(k.get("s") or msg.get("s") or "").upper()
    if not is_btc_symbol(sym):
        return None

    venue = forced_venue or market_of(sym)
    minute_idx = int(k["t"]) // 60000
    o = float(k["o"])
    h = float(k["h"])
    l = float(k["l"])
    c = float(k["c"])

    if venue == "COINM" or is_coin_m(sym):
        venue = "COINM"
        vol_usd = float(k["v"]) * 100.0
        taker_buy_usd = float(k["V"]) * 100.0
    else:
        vol_usd = float(k["q"])
        taker_buy_usd = float(k["Q"])

    delta_usd = 2.0 * taker_buy_usd - vol_usd
    return venue, Bar1m(minute_idx, o, h, l, c, vol_usd, taker_buy_usd, delta_usd,
                        bool(k.get("x", False)), time.time())


def parse_kline_rest(row: list, venue: str) -> Bar1m:
    """解析 Binance REST /klines 返回单条数组；COINM 使用 row[5]/row[9]*100，其余用 row[7]/row[10]。"""
    minute_idx = int(row[0]) // 60000
    o = float(row[1])
    h = float(row[2])
    l = float(row[3])
    c = float(row[4])
    if venue == "COINM":
        vol_usd = float(row[5]) * 100.0
        taker_buy_usd = float(row[9]) * 100.0
    else:
        vol_usd = float(row[7])
        taker_buy_usd = float(row[10])
    delta_usd = 2.0 * taker_buy_usd - vol_usd
    return Bar1m(minute_idx, o, h, l, c, vol_usd, taker_buy_usd, delta_usd)


# --------------------------------------------------------------------------
# 1m K 线内存缓存与多所市场状态中心
# --------------------------------------------------------------------------
class KlineStore:
    def __init__(self, max_minutes: int = 960) -> None:
        self.max_minutes = max_minutes
        self._lock = threading.RLock()
        self.bars: dict[str, dict[int, Bar1m]] = {
            "SPOT": {},
            "USDT": {},
            "USDC": {},
            "COINM": {},
        }

    def upsert(self, venue: str, bar: Bar1m) -> None:
        with self._lock:
            bucket = self.bars.setdefault(venue, {})
            previous = bucket.get(bar.minute_idx)
            if previous and previous.closed and not bar.closed:
                return
            bucket[bar.minute_idx] = bar
            if len(bucket) > self.max_minutes + 20:
                cutoff = bar.minute_idx - self.max_minutes
                for k in [idx for idx in bucket if idx < cutoff]:
                    del bucket[k]

    def get_bar(self, venue: str, minute_idx: int) -> Bar1m | None:
        with self._lock:
            return self.bars.get(venue, {}).get(minute_idx)

    def closed_bars(
        self, venue: str, start_ts: float, end_ts: float, *, as_of: float | None = None,
    ) -> list[Bar1m]:
        with self._lock:
            return [
                bar for idx in range(math.ceil(start_ts / 60), int(end_ts // 60))
                if (bar := self.bars[venue].get(idx)) is not None and bar.closed
                and (as_of is None or bar.received_at is None or bar.received_at <= as_of)
            ]

    def latest_bar(self, venue: str) -> Bar1m | None:
        with self._lock:
            bucket = self.bars.get(venue)
            if not bucket:
                return None
            return bucket[max(bucket)]

    def latest_price(self, preferred: str | None = None) -> float | None:
        order = [preferred] if preferred else []
        for v in ("USDT", "SPOT", "COINM", "USDC"):
            if v not in order:
                order.append(v)
        for v in order:
            b = self.latest_bar(v)
            if b is not None and b.close > 0:
                return b.close
        return None

    def window_flow(self, minutes: int, now_ts: float | None = None) -> dict:
        now = time.time() if now_ts is None else now_ts
        start_ts = now - max(1.0, float(minutes)) * 60.0
        max_idx = int(now // 60)

        with self._lock:
            spot_bars, usdt_bars, usdc_bars, coinm_bars = (
                [b for idx in range(int(start_ts // 60), max_idx + 1)
                 if (b := self.bars[venue].get(idx)) is not None
                 and (b.received_at is None or b.received_at <= now)]
                for venue in ("SPOT", "USDT", "USDC", "COINM")
            )

        spot_vol = sum(b.vol_usd for b in spot_bars)
        spot_delta = sum(b.delta_usd for b in spot_bars)
        perp_all = usdt_bars + usdc_bars + coinm_bars
        perp_vol = sum(b.vol_usd for b in perp_all)
        perp_delta = sum(b.delta_usd for b in perp_all)

        ref_bars = sorted(usdt_bars or spot_bars, key=lambda b: b.minute_idx)
        price_open = ref_bars[0].open if ref_bars else None
        price_close = ref_bars[-1].close if ref_bars else None
        price_high = max((b.high for b in ref_bars), default=None)
        price_low = min((b.low for b in ref_bars), default=None)
        price_chg = (
            (price_close / price_open - 1.0) * 100.0
            if (price_open and price_close and price_open > 0)
            else None
        )
        range_pct = (
            (price_high / price_low - 1.0) * 100.0
            if (price_low and price_high and price_low > 0)
            else None
        )

        spot_sorted = sorted(spot_bars, key=lambda b: b.minute_idx)
        spot_chg = (
            (spot_sorted[-1].close / spot_sorted[0].open - 1.0) * 100.0
            if (spot_sorted and spot_sorted[0].open > 0)
            else None
        )

        return {
            "spot_vol_usd": spot_vol,
            "spot_delta_usd": spot_delta,
            "perp_vol_usd": perp_vol,
            "perp_delta_usd": perp_delta,
            "price_open": price_open,
            "price_close": price_close,
            "usdt_price_close": usdt_bars[-1].close if usdt_bars else None,
            "price_high": price_high,
            "price_low": price_low,
            "price_change_pct": price_chg,
            "spot_change_pct": spot_chg,
            "range_pct": range_pct,
            "spot_bars": len(spot_bars),
            "perp_bars": len({bar.minute_idx for bar in perp_all}),
        }

    def minute_snapshot(self, minute_idx: int, *, closed_only: bool = False) -> dict:
        with self._lock:
            spot = self.bars["SPOT"].get(minute_idx)
            usdt = self.bars["USDT"].get(minute_idx)
            usdc = self.bars["USDC"].get(minute_idx)
            coinm = self.bars["COINM"].get(minute_idx)
        if closed_only and spot is not None and not spot.closed:
            spot = None
        perp_bars = [b for b in (usdt, usdc, coinm) if b is not None and (b.closed or not closed_only)]
        usdt_closed = usdt if usdt is not None and usdt.closed else None
        return {
            "usdt_close": usdt_closed.close if usdt_closed else None,
            "usdt_high": usdt_closed.high if usdt_closed else None,
            "usdt_low": usdt_closed.low if usdt_closed else None,
            "spot_close": spot.close if spot else None,
            "spot_vol_usd": spot.vol_usd if spot else None,
            "spot_delta_usd": spot.delta_usd if spot else None,
            "perp_vol_usd": sum(b.vol_usd for b in perp_bars) if perp_bars else None,
            "perp_delta_usd": sum(b.delta_usd for b in perp_bars) if perp_bars else None,
        }


OI_MARKETS = (
    ("binance", "BTCUSDT"), ("binance", "BTCUSDC"), ("binance", "BTCUSD_PERP"),
    ("bybit", "BTCUSDT"), ("bybit", "BTCUSD"),
    ("okx", "BTC-USDT-SWAP"), ("okx", "BTC-USD-SWAP"),
)
MARKET_FRESHNESS_SECONDS = 180.0
CB_PREMIUM_BASIS = "coinbase_btc_usd_binance_btc_usdt"


def _finite_number(value) -> float | None:
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def _book_mid(book: dict, bid_key: str, ask_key: str) -> float | None:
    bid, ask = _finite_number(book.get(bid_key)), _finite_number(book.get(ask_key))
    return (bid + ask) / 2 if bid is not None and ask is not None and 0 < bid <= ask else None


def _bybit_single_oi(data: dict, *, value: bool = False) -> float | None:
    single = _finite_number(data.get("singleOpenInterestValue" if value else "singleOpenInterest"))
    if single is not None:
        return single
    both = _finite_number(data.get("openInterestValue" if value else "openInterest"))
    return both / 2 if both is not None else None


@dataclass(frozen=True, slots=True)
class ContractOI:
    quantity: float
    unit: str
    btc: float | None
    received_at: float | None = None


class MarketState:
    """线程安全的多所 BTC 实时状态容器（Binance 基准价格 + 三所合并 OI + Coinbase 现货溢价）。"""

    def __init__(self, max_kline_minutes: int = 960) -> None:
        self._lock = threading.RLock()
        self.klines = KlineStore(max_minutes=max_kline_minutes)
        self.feed_health = FeedHealth()
        self.trade_tapes = {"SPOT": TradeTape(), "USDT": TradeTape()}

        self.usdt_mark: float | None = None
        self.usdt_index: float | None = None
        self.coinm_mark: float | None = None
        self.coinm_index: float | None = None
        self.usdt_basis_pct: float | None = None
        self.coinm_basis_pct: float | None = None
        self.usdt_funding_pct: float | None = None
        self.coinm_funding_pct: float | None = None

        self.oi_usdt_btc: float | None = None
        self.oi_usdc_btc: float | None = None
        self.oi_coinm_btc: float | None = None
        self.oi_total_btc: float | None = None      # Binance 合计（兼容旧字段）
        self.oi_binance_btc: float | None = None

        self.oi_bybit_usdt_btc: float | None = None
        self.oi_bybit_coinm_btc: float | None = None
        self.oi_bybit_btc: float | None = None
        self.bybit_funding_pct: float | None = None
        self.bybit_coinm_funding_pct: float | None = None

        self.oi_okx_usdt_btc: float | None = None
        self.oi_okx_coinm_btc: float | None = None
        self.oi_okx_btc: float | None = None
        self.okx_funding_pct: float | None = None

        self.oi_global_btc: float | None = None     # 当前可用交易所合并 OI

        self.coinbase_price: float | None = None
        self.coinbase_premium_pct: float | None = None
        self.cb_premium_history: deque[tuple[float, float]] = deque(maxlen=1600)

        self.top_ls_usdt: float | None = None
        self.global_ls_usdt: float | None = None
        self.top_ls_coinm: float | None = None
        self.global_ls_coinm: float | None = None

        self.last_oi_ts: float = 0.0
        self.last_ls_ts: float = 0.0
        self.last_ws_ts: float = 0.0

        # (ts, oi_binance_btc, oi_bybit_btc, oi_okx_btc) —— 缺失或熔断的交易所记为 None 以便同口径对比
        self.oi_minute_history: deque[tuple[float, float | None, float | None, float | None]] = deque(maxlen=1600)
        # hour_idx -> (oi_binance_btc, oi_bybit_btc, oi_okx_btc)
        self.oi_hourly_7d: dict[int, tuple[float | None, float | None, float | None]] = {}
        self._oi_contract_history: deque[tuple[float, dict[tuple[str, str], ContractOI]]] = deque(maxlen=1600)
        self._oi_contract_hourly: dict[float, dict[tuple[str, str], ContractOI]] = {}
        self._quote_history: deque[tuple[float, dict]] = deque(maxlen=1600)

    def record_cb_premium(self, ts: float, cb_price: float, bn_spot_price: float | None) -> float | None:
        with self._lock:
            self.coinbase_price = cb_price
            if bn_spot_price and bn_spot_price > 0 and cb_price > 0:
                prem = (cb_price / bn_spot_price - 1.0) * 100.0
                self.coinbase_premium_pct = prem
                if self.cb_premium_history and ts == self.cb_premium_history[-1][0]:
                    self.cb_premium_history[-1] = (ts, prem)
                elif not self.cb_premium_history or ts > self.cb_premium_history[-1][0]:
                    self.cb_premium_history.append((ts, prem))
                else:
                    items = sorted(list(self.cb_premium_history) + [(ts, prem)], key=lambda x: x[0])
                    dedup = {t: p for t, p in items}
                    self.cb_premium_history.clear()
                    self.cb_premium_history.extend([(t, dedup[t]) for t in sorted(dedup)[-1600:]])
                return prem
            return None

    def cb_premium_avg(self, hours: float, now_ts: float | None = None) -> float | None:
        now = time.time() if now_ts is None else now_ts
        cutoff = now - max(0.05, float(hours)) * 3600.0
        with self._lock:
            vals = [p for t, p in self.cb_premium_history if cutoff <= t <= now]
            return sum(vals) / len(vals) if vals else None

    def record_oi_snapshot(
        self,
        ts: float,
        oi_usdt: float | None,
        oi_usdc: float | None,
        oi_coinm: float | None,
        *,
        oi_bybit_usdt: float | None = None,
        oi_bybit_coinm: float | None = None,
        oi_okx_usdt: float | None = None,
        oi_okx_coinm: float | None = None,
        native: dict[tuple[str, str], ContractOI] | None = None,
    ) -> float:
        oi_bn = (
            (oi_usdt + oi_usdc + oi_coinm)
            if (oi_usdt is not None and oi_usdc is not None and oi_coinm is not None)
            else None
        )
        oi_bb = (
            (oi_bybit_usdt + oi_bybit_coinm)
            if (oi_bybit_usdt is not None and oi_bybit_coinm is not None)
            else None
        )
        oi_ox = (
            (oi_okx_usdt + oi_okx_coinm)
            if (oi_okx_usdt is not None and oi_okx_coinm is not None)
            else None
        )

        with self._lock:
            contracts = zip(OI_MARKETS, (
                oi_usdt, oi_usdc, oi_coinm, oi_bybit_usdt, oi_bybit_coinm, oi_okx_usdt, oi_okx_coinm,
            ))
            if native is None:
                native = {k: ContractOI(v, "BTC", v) for k, v in contracts if v is not None}
            self._oi_contract_history.append((ts, native.copy()))
            if ts >= self.last_oi_ts:
                self.oi_usdt_btc, self.oi_usdc_btc, self.oi_coinm_btc = oi_usdt, oi_usdc, oi_coinm
                self.oi_total_btc = self.oi_binance_btc = oi_bn
                self.oi_bybit_usdt_btc, self.oi_bybit_coinm_btc = oi_bybit_usdt, oi_bybit_coinm
                self.oi_bybit_btc = oi_bb
                self.oi_okx_usdt_btc, self.oi_okx_coinm_btc = oi_okx_usdt, oi_okx_coinm
                self.oi_okx_btc = oi_ox
                avail = [v for v in (oi_bn, oi_bb, oi_ox) if v is not None]
                self.oi_global_btc = sum(avail) if avail else None
                self.last_oi_ts = ts

            snap = (ts, oi_bn, oi_bb, oi_ox)
            if any(v is not None for v in (oi_bn, oi_bb, oi_ox)):
                if not self.oi_minute_history or ts >= self.oi_minute_history[-1][0]:
                    self.oi_minute_history.append(snap)
                else:
                    items = sorted(list(self.oi_minute_history) + [snap], key=lambda x: x[0])
                    dedup = {it[0]: it for it in items}
                    self.oi_minute_history.clear()
                    self.oi_minute_history.extend([dedup[k] for k in sorted(dedup)[-1600:]])

                hr = int(ts // 3600)
                prev_hr = self.oi_hourly_7d.get(hr, (None, None, None))
                self.oi_hourly_7d[hr] = (
                    oi_bn if oi_bn is not None else prev_hr[0],
                    oi_bb if oi_bb is not None else prev_hr[1],
                    oi_ox if oi_ox is not None else prev_hr[2],
                )
                if len(self.oi_hourly_7d) > 172:
                    cutoff = hr - 168
                    for k in [h for h in self.oi_hourly_7d if h < cutoff]:
                        del self.oi_hourly_7d[k]

        return self.oi_global_btc or 0.0

    def compare_contract_oi(
        self, start_ts: float, end_ts: float, *, hourly_start: bool = False,
    ) -> dict:
        """Compare the same contracts in samples available at each endpoint."""
        with self._lock:
            before = max((p for p in self._oi_contract_history
                          if start_ts - MARKET_FRESHNESS_SECONDS <= p[0] <= start_ts),
                         key=lambda p: p[0], default=None)
            after = max((p for p in self._oi_contract_history
                         if end_ts - MARKET_FRESHNESS_SECONDS <= p[0] <= end_ts),
                        key=lambda p: p[0], default=None)
            if hourly_start and before is None:
                hour = max((t for t in self._oi_contract_hourly if start_ts - 3600 < t <= start_ts),
                           default=None)
                if hour is not None:
                    before = (hour, self._oi_contract_hourly[hour])

        markets = []
        if before and after and before[0] < after[0]:
            for venue, symbol in OI_MARKETS:
                key = (venue, symbol)
                v0, v1 = before[1].get(key), after[1].get(key)
                if (v0 is None or v1 is None or v0.unit != v1.unit
                        or v0.quantity <= 0 or v1.quantity < 0 or not v0.btc or v0.btc <= 0):
                    continue
                ratio = v1.quantity / v0.quantity
                received_start = v0.received_at if v0.received_at is not None else before[0]
                received_end = v1.received_at if v1.received_at is not None else after[0]
                if not (received_start <= start_ts and end_ts - MARKET_FRESHNESS_SECONDS <= received_end <= end_ts):
                    continue
                if not hourly_start and start_ts - received_start > MARKET_FRESHNESS_SECONDS:
                    continue
                markets.append({
                    "exchange": venue, "symbol": symbol, "start_btc": v0.btc,
                    "end_btc": v0.btc * ratio, "change_pct": (ratio - 1.0) * 100.0,
                    "unit": v0.unit, "start_native": v0.quantity, "end_native": v1.quantity,
                    "start_received_at": received_start, "end_received_at": received_end,
                })
        start = sum(m["start_btc"] for m in markets)
        end = sum(m["end_btc"] for m in markets)
        return {"start_ts": before[0] if before else None, "end_ts": after[0] if after else None,
                "start_btc": start if markets else None, "end_btc": end if markets else None,
                "markets": markets, "change_btc": end - start if markets else None,
                "change_pct": (end - start) / start * 100.0 if markets else None}

    def record_quotes(self, ts: float, quotes: dict) -> None:
        with self._lock:
            self._quote_history.append((ts, quotes.copy()))

    def quotes_at(self, ts: float) -> dict:
        with self._lock:
            point = max((p for p in self._quote_history if ts - MARKET_FRESHNESS_SECONDS <= p[0] <= ts),
                        key=lambda p: p[0], default=None)
        return {"sample_ts": point[0], **point[1]} if point else {}

    def seed_oi_hourly(
        self,
        points: list[tuple],
        *,
        by_exchange: bool = False,
    ) -> None:
        """points 支持按所 (hr, bn_tot, bb_tot, ox_tot) [by_exchange=True] 或旧版 Binance (hr, u, uc, cm)。"""
        with self._lock:
            now_hr = int(time.time() // 3600)
            cutoff_hr = now_hr - 168
            seeded_min: list[tuple[float, float | None, float | None, float | None]] = []

            for p in points:
                hr = int(p[0])
                if hr < cutoff_hr:
                    continue
                if (
                    not by_exchange
                    and len(p) == 4
                    and p[1] is not None
                    and p[2] is not None
                    and p[3] is not None
                    and isinstance(p[2], (int, float))
                ):
                    # 兼容旧调用 (hr, u, uc, cm)
                    bn = float(p[1]) + float(p[2]) + float(p[3])
                    bb = None
                    ox = None
                else:
                    bn = p[1]
                    bb = p[2] if len(p) > 2 else None
                    ox = p[3] if len(p) > 3 else None

                prev = self.oi_hourly_7d.get(hr, (None, None, None))
                merged = (
                    bn if bn is not None else prev[0],
                    bb if bb is not None else prev[1],
                    ox if ox is not None else prev[2],
                )
                if any(v is not None and v > 0 for v in merged):
                    self.oi_hourly_7d[hr] = merged
                    if hr >= now_hr - 25:
                        seeded_min.append((float(hr * 3600), merged[0], merged[1], merged[2]))

            if seeded_min:
                merged_min = sorted(seeded_min + list(self.oi_minute_history), key=lambda x: x[0])
                dedup: dict[float, tuple[float, float | None, float | None, float | None]] = {}
                for it in merged_min:
                    dedup[it[0]] = it
                self.oi_minute_history.clear()
                self.oi_minute_history.extend([dedup[k] for k in sorted(dedup)[-1600:]])

    def latest_oi_tuple(self) -> tuple[float | None, float | None, float | None]:
        with self._lock:
            if self.oi_minute_history:
                last = self.oi_minute_history[-1]
                return (last[1], last[2], last[3])
            return self.oi_binance_btc, self.oi_bybit_btc, self.oi_okx_btc

    def oi_tuple_at_or_before(
        self, target_ts: float, max_after_s: float = 120.0
    ) -> tuple[float | None, float | None, float | None] | None:
        with self._lock:
            if not self.oi_minute_history:
                return None
            before = None
            for item in self.oi_minute_history:
                if item[0] <= target_ts:
                    before = (item[1], item[2], item[3])
                else:
                    if before is None and (item[0] - target_ts) <= max_after_s:
                        return (item[1], item[2], item[3])
                    break
            return before

    def oi_at_or_before(self, target_ts: float, max_after_s: float = 120.0) -> float | None:
        tup = self.oi_tuple_at_or_before(target_ts, max_after_s=max_after_s)
        if tup is None:
            return None
        vals = [v for v in tup if v is not None]
        return sum(vals) if vals else None

    def global_oi_delta(
        self,
        target_ts: float,
        ref_tuple: tuple[float | None, float | None, float | None] | None = None,
    ) -> tuple[float | None, float | None, float | None, float | None]:
        """同口径计算全网 ΔOI：仅对起止时刻均有数据的交易所求和，避免单所熔断导致假性暴跌。"""
        with self._lock:
            start_tup = ref_tuple if ref_tuple is not None else self.oi_tuple_at_or_before(target_ts)
            end_tup = self.latest_oi_tuple()
        if start_tup is None:
            return None, self.oi_global_btc, None, None
        common_pairs = [
            (s, e) for s, e in zip(start_tup, end_tup)
            if s is not None and e is not None and s > 0
        ]
        if not common_pairs:
            return None, self.oi_global_btc, None, None
        s_sum = sum(s for s, _ in common_pairs)
        e_sum = sum(e for _, e in common_pairs)
        delta_btc = e_sum - s_sum
        delta_pct = (delta_btc / s_sum) * 100.0 if s_sum > 0 else None
        return s_sum, e_sum, delta_btc, delta_pct

    def oi_7d_percentile(
        self, current_oi: float | None = None, *, now_ts: float | None = None,
    ) -> float | None:
        with self._lock:
            if now_ts is not None and not 0 <= now_ts - self.last_oi_ts <= MARKET_FRESHNESS_SECONDS:
                return None
            cur_tup = (self.oi_binance_btc, self.oi_bybit_btc, self.oi_okx_btc)
            active_idx = [i for i, v in enumerate(cur_tup) if v is not None]
            if not active_idx:
                return None
            cur_sum = current_oi if current_oi is not None else sum(cur_tup[i] for i in active_idx)  # type: ignore[misc]
            vals: list[float] = []
            for hr_tup in self.oi_hourly_7d.values():
                if all(hr_tup[i] is not None for i in active_idx):
                    vals.append(sum(hr_tup[i] for i in active_idx))  # type: ignore[misc]
            # 若全三所交集不足 12h，降级仅用 Binance 交集评估 7d 分位
            if len(vals) < 12 and self.oi_binance_btc is not None:
                vals = [hr_tup[0] for hr_tup in self.oi_hourly_7d.values() if hr_tup[0] is not None]
                cur_sum = self.oi_binance_btc
            if len(vals) < 12:
                return None
        less_eq = sum(1 for v in vals if v <= cur_sum)
        return 100.0 * less_eq / len(vals)

    def current_price(self) -> float | None:
        """主价格标尺锚定 Binance BTCUSDT。"""
        with self._lock:
            return (
                self.klines.latest_price("USDT")
                or self.usdt_mark
                or self.usdt_index
                or self.klines.latest_price("SPOT")
                or self.coinm_mark
            )

    def to_metric_row(self, minute_ts: int) -> dict:
        with self._lock:
            return {
                "minute_ts": minute_ts,
                "usdt_mark": self.usdt_mark,
                "usdt_index": self.usdt_index,
                "coinm_mark": self.coinm_mark,
                "usdt_basis_pct": self.usdt_basis_pct,
                "coinm_basis_pct": self.coinm_basis_pct,
                "usdt_funding_pct": self.usdt_funding_pct,
                "coinm_funding_pct": self.coinm_funding_pct,
                "oi_usdt_btc": self.oi_usdt_btc,
                "oi_usdc_btc": self.oi_usdc_btc,
                "oi_coinm_btc": self.oi_coinm_btc,
                "oi_total_btc": self.oi_total_btc,
                "top_ls_usdt": self.top_ls_usdt,
                "global_ls_usdt": self.global_ls_usdt,
                "top_ls_coinm": self.top_ls_coinm,
                "global_ls_coinm": self.global_ls_coinm,
                "oi_bybit_btc": self.oi_bybit_btc,
                "oi_okx_btc": self.oi_okx_btc,
                "oi_global_btc": self.oi_global_btc,
                "bybit_funding_pct": self.bybit_funding_pct,
                "okx_funding_pct": self.okx_funding_pct,
                "coinbase_price": self.coinbase_price,
                "coinbase_premium_cg_pct": self.coinbase_premium_pct,
            }


# --------------------------------------------------------------------------
# 防 IP 被 Ban 安全网 REST 客户端
# --------------------------------------------------------------------------
class RestError(Exception):
    pass


class RestBlocked(RestError):
    """触发本地 RPM 上限、权重水位刹车或 429/418 逐级熔断。"""


class ExchangeREST:
    def __init__(
        self,
        base: str,
        timeout: float = 6.0,
        backoff: float = 300.0,
        *,
        name: str = "exchange",
        max_rpm: int = 24,
        min_gap_s: float = 0.25,
        weight_soft: int = 1400,
        weight_hard: int = 1800,
        on_circuit_trip=None,
    ) -> None:
        self.name = name
        self.base = base.rstrip("/")
        self.timeout = timeout
        self.backoff = backoff
        self.max_rpm = max(1, int(max_rpm))
        self.min_gap_s = max(0.0, float(min_gap_s))
        self.weight_soft = int(weight_soft)
        self.weight_hard = int(weight_hard)
        self.on_circuit_trip = on_circuit_trip

        self.blocked_until = 0.0
        self.used_weight: str | None = None
        self.used_weight_int: int | None = None
        self.n_requests = 0
        self.consecutive_trips = 0
        self.total_trips = 0
        self._last_trip_ts = 0.0
        self._alerted_l3 = False
        self._req_times: deque[float] = deque()
        self._next_slot_ts = 0.0
        self._lock = threading.Lock()

    def _trip_rate_limit(self, retry_after: float, reason: str, proactive_pause: float | None = None) -> None:
        now = time.time()
        cb_args = None
        with self._lock:
            if proactive_pause is not None:
                self.blocked_until = max(self.blocked_until, now + proactive_pause)
                log.warning("[%s] proactive quota brake (%s) -> pausing %.0fs", self.name, reason, proactive_pause)
                return

            self.consecutive_trips += 1
            self.total_trips += 1
            self._last_trip_ts = now
            tiers = (max(60.0, self.backoff), 900.0, 1800.0)
            tier_pause = tiers[min(self.consecutive_trips - 1, len(tiers) - 1)]
            pause = min(3600.0, max(retry_after, tier_pause))
            self.blocked_until = max(self.blocked_until, now + pause)
            log.warning(
                "[%s] circuit breaker level %d (%s) -> pausing %.0fs",
                self.name,
                self.consecutive_trips,
                reason,
                pause,
            )
            if self.consecutive_trips >= 3 and not self._alerted_l3 and self.on_circuit_trip is not None:
                self._alerted_l3 = True
                cb_args = (self.name, pause, reason)

        if cb_args is not None:
            try:
                self.on_circuit_trip(*cb_args)
            except Exception:
                log.exception("[%s] on_circuit_trip callback error", self.name)

    def _reserve_slot(self) -> float:
        with self._lock:
            now = time.time()
            if now < self.blocked_until:
                raise RestBlocked(f"{self.name} paused ({self.blocked_until - now:.0f}s left)")
            while self._req_times and self._req_times[0] <= now - 60.0:
                self._req_times.popleft()
            if len(self._req_times) >= self.max_rpm:
                raise RestBlocked(f"{self.name} local rpm cap ({self.max_rpm}/m)")

            jitter = random.uniform(0.0, 0.06) if self.min_gap_s > 0 else 0.0
            slot = max(now, self._next_slot_ts)
            self._next_slot_ts = slot + self.min_gap_s + jitter
            self._req_times.append(slot)
            return max(0.0, slot - now)

    def get(self, path: str, params: dict | None = None):
        sleep_s = self._reserve_slot()
        if sleep_s > 0:
            time.sleep(sleep_s)

        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = f"{self.base}{path}{qs}"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "btctrace/2.0 (public market data)", "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw_bytes = resp.read()
                w = resp.headers.get("X-MBX-USED-WEIGHT-1M")
                bapi_rem = resp.headers.get("X-Bapi-Limit-Status")
                bapi_lim = resp.headers.get("X-Bapi-Limit")

            now = time.time()
            with self._lock:
                self.n_requests += 1
                if self.consecutive_trips > 0 and (now - self._last_trip_ts) >= 1800.0:
                    self.consecutive_trips = 0
                    self._alerted_l3 = False
                if w:
                    self.used_weight = w
                    try:
                        self.used_weight_int = int(w)
                    except ValueError:
                        pass

            if w and self.used_weight_int is not None:
                if self.weight_hard > 0 and self.used_weight_int >= self.weight_hard:
                    self._trip_rate_limit(0.0, f"weight {self.used_weight_int}>={self.weight_hard}", proactive_pause=180.0)
                elif self.weight_soft > 0 and self.used_weight_int >= self.weight_soft:
                    self._trip_rate_limit(0.0, f"weight {self.used_weight_int}>={self.weight_soft}", proactive_pause=90.0)

            if bapi_rem and bapi_lim:
                try:
                    rem, lim = float(bapi_rem), float(bapi_lim)
                    if lim > 0 and (rem / lim) < 0.25:
                        self._trip_rate_limit(0.0, f"Bybit quota {rem:.0f}/{lim:.0f}", proactive_pause=90.0)
                except ValueError:
                    pass

            data = json.loads(raw_bytes.decode("utf-8"))
            if isinstance(data, dict):
                if str(data.get("code") or "") == "50011":
                    self._trip_rate_limit(0.0, "OKX code 50011")
                    raise RestBlocked("OKX code 50011")
                if data.get("retCode") in (10006, 10018):
                    rc = data.get("retCode")
                    self._trip_rate_limit(0.0, f"Bybit retCode {rc}")
                    raise RestBlocked(f"Bybit retCode {rc}")
            return data
        except RestBlocked:
            raise
        except urllib.error.HTTPError as e:
            if e.code in (403, 418, 429):
                try:
                    retry = float(e.headers.get("Retry-After") or 0)
                except ValueError:
                    retry = 0.0
                self._trip_rate_limit(retry, f"HTTP {e.code}")
                raise RestBlocked(f"HTTP {e.code}") from None
            raise RestError(f"HTTP {e.code}") from None
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
            raise RestError(f"{type(e).__name__}: {e}") from None

    def status_dict(self, now: float | None = None) -> dict:
        ts = time.time() if now is None else now
        with self._lock:
            while self._req_times and self._req_times[0] <= ts - 60.0:
                self._req_times.popleft()
            return {
                "name": self.name,
                "rpm_used": len(self._req_times),
                "max_rpm": self.max_rpm,
                "used_weight": self.used_weight,
                "used_weight_int": self.used_weight_int,
                "blocked_remaining_s": max(0.0, self.blocked_until - ts),
                "consecutive_trips": self.consecutive_trips,
                "total_trips": self.total_trips,
                "n_requests": self.n_requests,
            }


BinanceREST = ExchangeREST


# --------------------------------------------------------------------------
# WS 消息分流与重连风暴保护
# --------------------------------------------------------------------------
def handle_ws_message(raw: str | bytes, forced_venue: str | None, state: MarketState, on_liq,
                      *, name: str | None = None) -> None:
    msg = json.loads(raw)
    items = msg if isinstance(msg, list) else [msg]
    now = time.time()
    for m in items:
        if isinstance(m, dict) and "data" in m:
            m = m["data"]
        if not isinstance(m, dict):
            continue
        ev_type = m.get("e")
        if ev_type == "forceOrder":
            liq = parse_btc_force_order(m)
            if liq:
                state.last_ws_ts = now
                if name:
                    state.feed_health.ready(name, now)
                    state.feed_health.seen(name, liq.arrival, liq.ts or None, liquidation=True)
                on_liq(liq)
        elif ev_type == "kline":
            parsed = parse_kline_ws(m, forced_venue=forced_venue)
            if parsed:
                venue, bar = parsed
                state.klines.upsert(venue, bar)
                state.last_ws_ts = now
                if name:
                    state.feed_health.ready(name, now)
                    event_ts = m.get("E")
                    state.feed_health.seen(name, now, event_ts / 1000 if isinstance(event_ts, int) else None)
        elif ev_type == "aggTrade" and forced_venue in state.trade_tapes:
            event_ts = state.trade_tapes[forced_venue].add(m)
            if name and event_ts is not None:
                state.feed_health.ready(name, now)
                state.feed_health.seen(name, now, event_ts)


class _WsStormGuard:
    def __init__(self, max_reconnects_10m: int = 8, cooldown_s: float = 120.0) -> None:
        self.max_reconnects = max(2, int(max_reconnects_10m))
        self.cooldown_s = max(10.0, float(cooldown_s))
        self.hits: deque[float] = deque()

    def record_disconnect(self, now: float | None = None) -> float:
        ts = time.time() if now is None else now
        while self.hits and self.hits[0] < ts - 600.0:
            self.hits.popleft()
        self.hits.append(ts)
        if len(self.hits) >= self.max_reconnects:
            self.hits.clear()
            return self.cooldown_s + random.uniform(0.0, 10.0)
        return 0.0


# --------------------------------------------------------------------------
# 多所采集器主类：暖机 + REST 轮询 + 6 路 WS 流
# --------------------------------------------------------------------------
class MarketCollector:
    def __init__(self, cfg: dict, state: MarketState, on_circuit_trip=None) -> None:
        self.cfg = cfg
        self.state = state
        s = cfg["source"]
        sf = cfg.get("safety", {})
        timeout = float(s.get("request_timeout", 6.0))
        backoff = float(s.get("backoff_seconds", 300.0))
        min_gap = float(sf.get("min_request_gap_seconds", 0.25))
        w_soft = int(sf.get("binance_weight_soft_limit", 1400))
        w_hard = int(sf.get("binance_weight_hard_limit", 1800))

        self.fapi = ExchangeREST(
            s["fapi_rest_url"], timeout, backoff,
            name="binance-fapi", max_rpm=int(sf.get("binance_fapi_max_rpm", 24)),
            min_gap_s=min_gap, weight_soft=w_soft, weight_hard=w_hard, on_circuit_trip=on_circuit_trip,
        )
        self.dapi = ExchangeREST(
            s["dapi_rest_url"], timeout, backoff,
            name="binance-dapi", max_rpm=int(sf.get("binance_dapi_max_rpm", 18)),
            min_gap_s=min_gap, weight_soft=w_soft, weight_hard=w_hard, on_circuit_trip=on_circuit_trip,
        )
        self.spot = ExchangeREST(
            s["spot_rest_url"], timeout, backoff,
            name="binance-spot", max_rpm=int(sf.get("binance_spot_max_rpm", 12)),
            min_gap_s=min_gap, weight_soft=w_soft, weight_hard=w_hard, on_circuit_trip=on_circuit_trip,
        )
        self.bybit = ExchangeREST(
            s.get("bybit_rest_url", "https://api.bybit.com"), timeout, backoff,
            name="bybit", max_rpm=int(sf.get("bybit_max_rpm", 20)),
            min_gap_s=min_gap, weight_soft=0, weight_hard=0, on_circuit_trip=on_circuit_trip,
        )
        self.okx = ExchangeREST(
            s.get("okx_rest_url", "https://www.okx.com"), timeout, backoff,
            name="okx", max_rpm=int(sf.get("okx_max_rpm", 20)),
            min_gap_s=min_gap, weight_soft=0, weight_hard=0, on_circuit_trip=on_circuit_trip,
        )
        self.coinbase = ExchangeREST(
            s.get("coinbase_rest_url", "https://api.exchange.coinbase.com"), timeout, backoff,
            name="coinbase", max_rpm=int(sf.get("coinbase_max_rpm", 12)),
            min_gap_s=min_gap, weight_soft=0, weight_hard=0, on_circuit_trip=on_circuit_trip,
        )
        self._fast_lock = threading.Lock()
        self._last_fast_ts = 0.0

    def safety_summary(self, now: float | None = None) -> dict:
        clients = (self.fapi, self.dapi, self.spot, self.bybit, self.okx, self.coinbase)
        stats = [c.status_dict(now) for c in clients]
        blocked = [s for s in stats if s["blocked_remaining_s"] > 0]
        total_trips = sum(s["total_trips"] for s in stats)
        fapi_w = self.fapi.used_weight
        return {
            "status": "degraded" if blocked else "ok",
            "blocked": blocked,
            "total_trips": total_trips,
            "binance_weight": fapi_w,
            "clients": stats,
        }

    def poll_fast(self, min_gap: float = 0.0) -> bool:
        """拉取多所实时 OI、基差、资金费率与 Coinbase 现货价（支持防抖与软降级）。"""
        with self._fast_lock:
            now = time.time()
            if min_gap > 0 and (now - self._last_fast_ts) < min_gap:
                return False

            s_cfg = self.cfg["source"]
            tasks: dict = {
                "oi_usdt": lambda: self.fapi.get("/fapi/v1/openInterest", {"symbol": "BTCUSDT"}),
                "oi_usdc": lambda: self.fapi.get("/fapi/v1/openInterest", {"symbol": "BTCUSDC"}),
                "prem_usdt": lambda: self.fapi.get("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"}),
                "oi_coinm": lambda: self.dapi.get("/dapi/v1/openInterest", {"symbol": "BTCUSD_PERP"}),
                "prem_coinm": lambda: self.dapi.get("/dapi/v1/premiumIndex", {"symbol": "BTCUSD_PERP"}),
                "bn_spot_book": lambda: self.spot.get("/api/v3/ticker/bookTicker", {"symbol": "BTCUSDT"}),
            }
            if s_cfg.get("bybit_enabled", True):
                tasks["bb_lin"] = lambda: self.bybit.get("/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
                tasks["bb_inv"] = lambda: self.bybit.get("/v5/market/tickers", {"category": "inverse", "symbol": "BTCUSD"})
            if s_cfg.get("okx_enabled", True):
                tasks["ox_oi_u"] = lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USDT"})
                tasks["ox_oi_c"] = lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USD"})
                tasks["ox_fr"] = lambda: self.okx.get("/api/v5/public/funding-rate", {"instId": "BTC-USDT-SWAP"})
            if s_cfg.get("coinbase_enabled", True):
                tasks["cb_tk"] = lambda: self.coinbase.get("/products/BTC-USD/ticker")
                tasks["bn_spot_trade"] = lambda: self.spot.get("/api/v3/trades", {"symbol": "BTCUSDT", "limit": 1})

            res: dict = {}
            timings: dict[str, tuple[float, float]] = {}
            errors: list[str] = []

            def timed_request(fn):
                start = time.time()
                payload = fn()
                return payload, (start, time.time())

            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = {k: pool.submit(timed_request, fn) for k, fn in tasks.items()}
                for k, fut in futs.items():
                    try:
                        res[k], timings[k] = fut.result()
                    except Exception as e:
                        errors.append(f"{k}:{e}")

            if errors:
                log.debug("poll_fast partial errors: %s", "; ".join(errors[:6]))

            with self.state._lock:
                ts_now = time.time()
                pu = res.get("prem_usdt")
                usdt_basis = coinm_basis = usdt_funding = coinm_funding = cm_mark = None
                if isinstance(pu, dict):
                    mk = float(pu.get("markPrice") or 0)
                    ix = float(pu.get("indexPrice") or 0)
                    fr = pu.get("lastFundingRate")
                    if mk > 0:
                        self.state.usdt_mark = mk
                    if ix > 0:
                        self.state.usdt_index = ix
                    if mk > 0 and ix > 0:
                        usdt_basis = self.state.usdt_basis_pct = (mk / ix - 1.0) * 100.0
                    if fr not in (None, ""):
                        usdt_funding = self.state.usdt_funding_pct = float(fr) * 100.0

                pc = res.get("prem_coinm")
                if isinstance(pc, list):
                    pc = pc[0] if pc else {}
                if isinstance(pc, dict) and pc:
                    mk = float(pc.get("markPrice") or 0)
                    ix = float(pc.get("indexPrice") or 0)
                    fr = pc.get("lastFundingRate")
                    if mk > 0:
                        cm_mark = self.state.coinm_mark = mk
                    if ix > 0:
                        self.state.coinm_index = ix
                    if mk > 0 and ix > 0:
                        coinm_basis = self.state.coinm_basis_pct = (mk / ix - 1.0) * 100.0
                    if fr not in (None, ""):
                        coinm_funding = self.state.coinm_funding_pct = float(fr) * 100.0

                oi_u = _finite_number((res.get("oi_usdt") or {}).get("openInterest"))
                oi_uc = _finite_number((res.get("oi_usdc") or {}).get("openInterest"))
                cm_contracts = _finite_number((res.get("oi_coinm") or {}).get("openInterest"))
                oi_cm = cm_contracts * 100.0 / cm_mark if cm_contracts is not None and cm_mark else None

                # Bybit
                oi_bb_u = oi_bb_cm = bb_inverse_usd = None
                bb_lin = (res.get("bb_lin") or {}).get("result", {}).get("list") or []
                if bb_lin:
                    tk = bb_lin[0]
                    oi_bb_u = _bybit_single_oi(tk)
                    if tk.get("fundingRate") not in (None, ""):
                        self.state.bybit_funding_pct = float(tk["fundingRate"]) * 100.0
                bb_inv = (res.get("bb_inv") or {}).get("result", {}).get("list") or []
                if bb_inv:
                    tk = bb_inv[0]
                    bb_inverse_usd = _bybit_single_oi(tk)
                    oi_bb_cm = _bybit_single_oi(tk, value=True)
                    if tk.get("fundingRate") not in (None, ""):
                        self.state.bybit_coinm_funding_pct = float(tk["fundingRate"]) * 100.0

                # OKX
                oi_ox_u = oi_ox_cm = ox_inverse_contracts = None
                ox_u_list = (res.get("ox_oi_u") or {}).get("data") or []
                if ox_u_list and ox_u_list[0].get("oiCcy") not in (None, ""):
                    oi_ox_u = float(ox_u_list[0]["oiCcy"])
                ox_c_list = (res.get("ox_oi_c") or {}).get("data") or []
                if ox_c_list:
                    ox_inverse_contracts = _finite_number(ox_c_list[0].get("oi"))
                    oi_ox_cm = _finite_number(ox_c_list[0].get("oiCcy"))
                ox_fr_list = (res.get("ox_fr") or {}).get("data") or []
                if ox_fr_list and ox_fr_list[0].get("fundingRate") not in (None, ""):
                    self.state.okx_funding_pct = float(ox_fr_list[0]["fundingRate"]) * 100.0

                spot_quotes = self._spot_quotes(res, timings, ts_now)
                self.state.record_quotes(ts_now, {
                    "usdt_basis_pct": usdt_basis,
                    "coinm_basis_pct": coinm_basis,
                    "usdt_funding_pct": usdt_funding,
                    "coinm_funding_pct": coinm_funding,
                    **spot_quotes,
                })
                amounts = (
                    (oi_u, "BTC", oi_u), (oi_uc, "BTC", oi_uc), (cm_contracts, "contracts", oi_cm),
                    (oi_bb_u, "BTC", oi_bb_u), (bb_inverse_usd, "USD", oi_bb_cm),
                    (oi_ox_u, "BTC", oi_ox_u), (ox_inverse_contracts, "contracts", oi_ox_cm),
                )
                oi_keys = ("oi_usdt", "oi_usdc", "oi_coinm", "bb_lin", "bb_inv", "ox_oi_u", "ox_oi_c")
                native_oi = {}
                for key, endpoint, (qty, unit, btc) in zip(OI_MARKETS, oi_keys, amounts):
                    if qty is not None and qty >= 0:
                        received = timings[endpoint][1]
                        native_oi[key] = ContractOI(qty, unit, btc, received)
                        self.state.feed_health.seen(f"{key[0]}_oi", received)
                if "cb_tk" in spot_quotes["spot_quote_times"]:
                    self.state.feed_health.seen("coinbase_quote", spot_quotes["spot_quote_times"]["cb_tk"],
                                                spot_quotes["cb_trade_ts"])
                self.state.record_oi_snapshot(
                    ts_now, oi_u, oi_uc, oi_cm, oi_bybit_usdt=oi_bb_u, oi_bybit_coinm=oi_bb_cm,
                    oi_okx_usdt=oi_ox_u, oi_okx_coinm=oi_ox_cm,
                    native=native_oi,
                )
            if res:
                self._last_fast_ts = ts_now
                return True
            return False

    def _spot_quotes(self, res: dict, timings: dict[str, tuple[float, float]], now: float) -> dict:
        """Keep the perpetual basis separate from the CoinGlass-style spot premium."""
        max_span = 5.0
        received = {}
        basis = None
        spot_book = res.get("bn_spot_book")
        if isinstance(spot_book, dict) and "bn_spot_book" in timings:
            start, end = timings["bn_spot_book"]
            mid = _book_mid(spot_book, "bidPrice", "askPrice")
            if mid and 0 <= now - start <= max_span and start <= end <= now:
                received["bn_spot_book"] = end
                bar = self.state.klines.latest_bar("USDT")
                if bar and bar.received_at is not None and 0 <= now - bar.received_at <= max_span:
                    basis = (bar.close / mid - 1.0) * 100.0

        cb_tick = res.get("cb_tk")
        cb = cb_ts = None
        if isinstance(cb_tick, dict) and "cb_tk" in timings:
            cb = _finite_number(cb_tick.get("price"))
            try:
                parsed = datetime.fromisoformat(cb_tick["time"].replace("Z", "+00:00"))
                if parsed.tzinfo is not None:
                    cb_ts = parsed.timestamp()
            except (KeyError, TypeError, ValueError, AttributeError):
                pass
            if cb and cb > 0 and cb_ts is not None:
                received["cb_tk"] = timings["cb_tk"][1]

        bn_rows = res.get("bn_spot_trade")
        bn = bn_ts = None
        if isinstance(bn_rows, list) and bn_rows and isinstance(bn_rows[-1], dict) and "bn_spot_trade" in timings:
            bn = _finite_number(bn_rows[-1].get("price"))
            ts_ms = _finite_number(bn_rows[-1].get("time"))
            if bn and bn > 0 and ts_ms is not None:
                bn_ts = ts_ms / 1000
                received["bn_spot_trade"] = timings["bn_spot_trade"][1]

        premium = None
        if (cb_ts is not None and bn_ts is not None
                and -1 <= now - cb_ts <= max_span and -1 <= now - bn_ts <= max_span
                and abs(cb_ts - bn_ts) <= max_span and cb and cb > 0 and bn and bn > 0):
            premium = self.state.record_cb_premium(min(now, max(cb_ts, bn_ts)), cb, bn)
        if premium is None:
            self.state.coinbase_premium_pct = None
            if cb and cb > 0:
                self.state.coinbase_price = cb
        return {"coinbase_premium_pct": premium, "cb_premium_basis": CB_PREMIUM_BASIS,
                "cb_trade_ts": cb_ts, "bn_spot_trade_ts": bn_ts,
                "perp_spot_basis_pct": basis, "spot_quote_times": received}

    def poll_ls(self) -> bool:
        """拉取 Binance 5m 大户持仓多空比与全网账户多空比。"""
        tasks = {
            "top_u": lambda: self.fapi.get("/futures/data/topLongShortPositionRatio", {"symbol": "BTCUSDT", "period": "5m", "limit": 1}),
            "glob_u": lambda: self.fapi.get("/futures/data/globalLongShortAccountRatio", {"symbol": "BTCUSDT", "period": "5m", "limit": 1}),
            "top_c": lambda: self.dapi.get("/futures/data/topLongShortPositionRatio", {"pair": "BTCUSD", "period": "5m", "limit": 1}),
            "glob_c": lambda: self.dapi.get("/futures/data/globalLongShortAccountRatio", {"pair": "BTCUSD", "period": "5m", "limit": 1}),
        }
        res: dict = {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = {k: pool.submit(fn) for k, fn in tasks.items()}
            for k, fut in futs.items():
                try:
                    res[k] = fut.result()
                except Exception as e:
                    log.debug("poll_ls %s error: %s", k, e)

        def _latest_ratio(rows) -> float | None:
            if isinstance(rows, list) and rows:
                return float(rows[-1]["longShortRatio"])
            return None

        with self.state._lock:
            for key, attr in (
                ("top_u", "top_ls_usdt"),
                ("glob_u", "global_ls_usdt"),
                ("top_c", "top_ls_coinm"),
                ("glob_c", "global_ls_coinm"),
            ):
                val = _latest_ratio(res.get(key))
                if val is not None:
                    setattr(self.state, attr, val)
            if res:
                self.state.last_ls_ts = time.time()
        return bool(res)

    def warmup(self, db: Database | None = None, hours_kline: int = 8) -> dict:
        """启动历史暖机：回填 Binance 1m K线/多空比 + 三所 7d 1h OI + Coinbase 近5.8h 现货溢价。"""
        cutoff = time.time()
        limit_1m = min(1000, max(60, int(hours_kline * 60) + 10))
        summary = {"klines": 0, "oi_hours": 0, "ls_points": 0, "cb_points": 0, "errors": []}
        s_cfg = self.cfg["source"]

        tasks: dict = {
            "k_spot": lambda: self.spot.get("/api/v3/klines", {"symbol": "BTCUSDT", "interval": "1m", "limit": limit_1m}),
            "k_usdt": lambda: self.fapi.get("/fapi/v1/klines", {"symbol": "BTCUSDT", "interval": "1m", "limit": limit_1m}),
            "k_usdc": lambda: self.fapi.get("/fapi/v1/klines", {"symbol": "BTCUSDC", "interval": "1m", "limit": limit_1m}),
            "k_coinm": lambda: self.dapi.get("/dapi/v1/klines", {"symbol": "BTCUSD_PERP", "interval": "1m", "limit": limit_1m}),
            "oi_h_usdt": lambda: self.fapi.get("/futures/data/openInterestHist", {"symbol": "BTCUSDT", "period": "1h", "limit": 168}),
            "oi_h_usdc": lambda: self.fapi.get("/futures/data/openInterestHist", {"symbol": "BTCUSDC", "period": "1h", "limit": 168}),
            "oi_h_coinm": lambda: self.dapi.get("/futures/data/openInterestHist", {"pair": "BTCUSD", "contractType": "PERPETUAL", "period": "1h", "limit": 168}),
            "ls_top_u": lambda: self.fapi.get("/futures/data/topLongShortPositionRatio", {"symbol": "BTCUSDT", "period": "5m", "limit": 100}),
            "ls_glob_u": lambda: self.fapi.get("/futures/data/globalLongShortAccountRatio", {"symbol": "BTCUSDT", "period": "5m", "limit": 100}),
            "ls_top_c": lambda: self.dapi.get("/futures/data/topLongShortPositionRatio", {"pair": "BTCUSD", "period": "5m", "limit": 100}),
            "ls_glob_c": lambda: self.dapi.get("/futures/data/globalLongShortAccountRatio", {"pair": "BTCUSD", "period": "5m", "limit": 100}),
        }
        if s_cfg.get("bybit_enabled", True):
            tasks["bb_oi_h_u"] = lambda: self.bybit.get("/v5/market/open-interest", {"category": "linear", "symbol": "BTCUSDT", "intervalTime": "1h", "limit": 168})
            tasks["bb_oi_h_c"] = lambda: self.bybit.get("/v5/market/open-interest", {"category": "inverse", "symbol": "BTCUSD", "intervalTime": "1h", "limit": 168})
        if s_cfg.get("okx_enabled", True):
            tasks["ox_oi_h_u"] = lambda: self.okx.get("/api/v5/rubik/stat/contracts/open-interest-history", {"instId": "BTC-USDT-SWAP", "period": "1H", "limit": 100})
            tasks["ox_oi_h_c"] = lambda: self.okx.get("/api/v5/rubik/stat/contracts/open-interest-history", {"instId": "BTC-USD-SWAP", "period": "1H", "limit": 100})
        if s_cfg.get("coinbase_enabled", True):
            tasks["cb_candles"] = lambda: self.coinbase.get("/products/BTC-USD/candles", {"granularity": 60})

        raw: dict = {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = {k: pool.submit(fn) for k, fn in tasks.items()}
            for k, fut in futs.items():
                try:
                    raw[k] = fut.result()
                except Exception as e:
                    summary["errors"].append(f"{k}: {e}")

        # 补抓 OKX 第 2 页把 100h 拉满至 ~168h
        if s_cfg.get("okx_enabled", True):
            for key, inst_id in (("ox_oi_h_u", "BTC-USDT-SWAP"), ("ox_oi_h_c", "BTC-USD-SWAP")):
                rows = (raw.get(key) or {}).get("data") or []
                if len(rows) >= 90:
                    oldest = rows[-1][0]
                    try:
                        p2 = self.okx.get(
                            "/api/v5/rubik/stat/contracts/open-interest-history",
                            {"instId": inst_id, "period": "1H", "limit": 72, "end": oldest},
                        )
                        rows.extend((p2 or {}).get("data") or [])
                    except Exception as e:
                        summary["errors"].append(f"{key}_p2: {e}")

        # 1) 写入 Binance 1m K 线 & 数据库回填字典
        db_minutes: dict[int, dict] = {}
        spot_closes: dict[int, float] = {}
        for k_key, venue in (("k_spot", "SPOT"), ("k_usdt", "USDT"), ("k_usdc", "USDC"), ("k_coinm", "COINM")):
            rows = raw.get(k_key)
            if not isinstance(rows, list):
                continue
            for r in rows:
                bar = parse_kline_rest(r, venue)
                if (bar.minute_idx + 1) * 60 > cutoff:
                    continue
                self.state.klines.upsert(venue, bar)
                summary["klines"] += 1
                m_ts = bar.minute_idx * 60
                rec = db_minutes.setdefault(m_ts, {"minute_ts": m_ts})
                if venue == "SPOT":
                    spot_closes[bar.minute_idx] = bar.close
                    rec["spot_close"] = bar.close
                    rec["spot_vol_usd"] = bar.vol_usd
                    rec["spot_delta_usd"] = bar.delta_usd
                else:
                    rec["perp_vol_usd"] = (rec.get("perp_vol_usd") or 0.0) + bar.vol_usd
                    rec["perp_delta_usd"] = (rec.get("perp_delta_usd") or 0.0) + bar.delta_usd
                    if venue == "USDT":
                        rec.update(usdt_close=bar.close, usdt_high=bar.high, usdt_low=bar.low)
                    elif venue == "COINM":
                        rec.setdefault("coinm_mark", bar.close)

        # 2) 使用同一分钟的两所现货收盘价回填 CB 溢价
        cb_rows = raw.get("cb_candles")
        if isinstance(cb_rows, list):
            for c in sorted(cb_rows, key=lambda x: x[0]):
                try:
                    t_sec, cb_close = int(c[0]), float(c[4])
                except (IndexError, TypeError, ValueError):
                    continue
                m_idx = t_sec // 60
                bn_p = spot_closes.get(m_idx)
                if t_sec + 60 > cutoff or bn_p is None:
                    continue
                prem = self.state.record_cb_premium(float(t_sec + 60), cb_close, bn_p)
                if prem is not None:
                    m_ts = m_idx * 60
                    rec = db_minutes.setdefault(m_ts, {"minute_ts": m_ts})
                    rec["coinbase_price"] = cb_close
                    rec["coinbase_premium_cg_pct"] = prem
                    summary["cb_points"] += 1

        # 3) 对齐三所 7 天 1h 历史 OI
        bn_px_hr: dict[int, float] = {}
        u_map: dict[int, float] = {}
        for r in (raw.get("oi_h_usdt") or []):
            hr = int(r["timestamp"]) // 3600000
            btc = float(r["sumOpenInterest"])
            usd = float(r.get("sumOpenInterestValue") or 0)
            u_map[hr] = btc
            if btc > 0 and usd > 0:
                bn_px_hr[hr] = usd / btc
        uc_map = {int(r["timestamp"]) // 3600000: float(r["sumOpenInterest"]) for r in (raw.get("oi_h_usdc") or [])}
        cm_map = {int(r["timestamp"]) // 3600000: float(r["sumOpenInterestValue"]) for r in (raw.get("oi_h_coinm") or [])}
        cm_native = {int(r["timestamp"]) // 3600000: _finite_number(r.get("sumOpenInterest"))
                     for r in (raw.get("oi_h_coinm") or [])}

        bb_u_map = {
            int(r["timestamp"]) // 3600000: oi
            for r in ((raw.get("bb_oi_h_u") or {}).get("result", {}).get("list") or [])
            if (oi := _bybit_single_oi(r)) is not None
        }
        bb_c_usd_map = {
            int(r["timestamp"]) // 3600000: oi
            for r in ((raw.get("bb_oi_h_c") or {}).get("result", {}).get("list") or [])
            if (oi := _bybit_single_oi(r)) is not None
        }
        ox_u_map = {
            int(r[0]) // 3600000: float(r[2])
            for r in ((raw.get("ox_oi_h_u") or {}).get("data") or [])
            if len(r) >= 3
        }
        ox_c_map = {
            int(r[0]) // 3600000: float(r[2])
            for r in ((raw.get("ox_oi_h_c") or {}).get("data") or [])
            if len(r) >= 3
        }
        ox_c_native = {
            int(r[0]) // 3600000: _finite_number(r[1])
            for r in ((raw.get("ox_oi_h_c") or {}).get("data") or []) if len(r) >= 3
        }

        all_hrs = sorted(set(u_map) | set(uc_map) | set(cm_map) | set(bb_u_map) | set(bb_c_usd_map)
                         | set(ox_u_map) | set(ox_c_map))
        oi_points: list[tuple] = []
        hourly_contracts = {}
        for hr in all_hrs:
            bn_tot = (u_map[hr] + uc_map[hr] + cm_map[hr]) if (hr in u_map and hr in uc_map and hr in cm_map) else None
            px = bn_px_hr.get(hr)
            bb_c_btc = bb_c_usd_map[hr] / px if px and hr in bb_c_usd_map else None
            bb_tot = (bb_u_map[hr] + bb_c_btc) if hr in bb_u_map and bb_c_btc is not None else None
            ox_tot = (ox_u_map[hr] + ox_c_map[hr]) if (hr in ox_u_map and hr in ox_c_map) else None
            if any(v is not None for v in (bn_tot, bb_tot, ox_tot)):
                oi_points.append((hr, bn_tot, bb_tot, ox_tot))
            u, uc, bb_u, ox_u = u_map.get(hr), uc_map.get(hr), bb_u_map.get(hr), ox_u_map.get(hr)
            values = ((u, "BTC", u), (uc, "BTC", uc), (cm_native.get(hr), "contracts", cm_map.get(hr)),
                      (bb_u, "BTC", bb_u), (bb_c_usd_map.get(hr), "USD", bb_c_btc),
                      (ox_u, "BTC", ox_u), (ox_c_native.get(hr), "contracts", ox_c_map.get(hr)))
            hourly_contracts[float(hr * 3600)] = {
                k: ContractOI(qty, unit, btc) for k, (qty, unit, btc) in zip(OI_MARKETS, values) if qty is not None
            }

        with self.state._lock:
            self.state._oi_contract_hourly.update(hourly_contracts)

        if oi_points:
            self.state.seed_oi_hourly(oi_points, by_exchange=True)
            summary["oi_hours"] = len(oi_points)
            for hr, bn_tot, bb_tot, ox_tot in oi_points[-25:]:
                m_ts = hr * 3600
                rec = db_minutes.setdefault(m_ts, {"minute_ts": m_ts})
                if bn_tot is not None:
                    rec["oi_usdt_btc"] = u_map.get(hr)
                    rec["oi_usdc_btc"] = uc_map.get(hr)
                    rec["oi_coinm_btc"] = cm_map.get(hr)
                    rec["oi_total_btc"] = bn_tot
                if bb_tot is not None:
                    rec["oi_bybit_btc"] = bb_tot
                if ox_tot is not None:
                    rec["oi_okx_btc"] = ox_tot
                avail = [v for v in (bn_tot, bb_tot, ox_tot) if v is not None]
                if avail:
                    rec["oi_global_btc"] = sum(avail)

        # 4) 多空比历史回填
        for key, col in (
            ("ls_top_u", "top_ls_usdt"),
            ("ls_glob_u", "global_ls_usdt"),
            ("ls_top_c", "top_ls_coinm"),
            ("ls_glob_c", "global_ls_coinm"),
        ):
            rows = raw.get(key)
            if isinstance(rows, list) and rows:
                with self.state._lock:
                    setattr(self.state, col, float(rows[-1]["longShortRatio"]))
                    self.state.last_ls_ts = time.time()
                for r in rows:
                    m_ts = (int(r["timestamp"]) // 60000) * 60
                    rec = db_minutes.setdefault(m_ts, {"minute_ts": m_ts})
                    rec[col] = float(r["longShortRatio"])
                    summary["ls_points"] += 1

        # 5) 立刻刷新当前最新实时多所 OI、基差、费率与 CB 溢价
        self.poll_fast()

        if db is not None and db_minutes:
            db.upsert_metrics_bulk(db_minutes.values())

        return summary

    def probe(self) -> dict:
        """自检 4 家交易所全部 WS 握手与公开 REST 端点连通性。"""
        import base64
        import os
        import socket
        import ssl

        results = {"ws": {}, "rest": {}, "ok": True}
        s_cfg = self.cfg["source"]
        ws_targets = [
            ("fstream", s_cfg["fstream_ws_url"]),
            ("dstream", s_cfg["dstream_ws_url"]),
            ("spot", s_cfg["spot_ws_url"]),
        ]
        if s_cfg.get("bybit_enabled", True):
            ws_targets.append(("bybit_lin", s_cfg["bybit_linear_ws_url"]))
            ws_targets.append(("bybit_inv", s_cfg["bybit_inverse_ws_url"]))
        if s_cfg.get("okx_enabled", True):
            ws_targets.append(("okx", s_cfg["okx_ws_url"]))
        if s_cfg.get("trade_flow_enabled", True):
            ws_targets.extend((("trade_spot", s_cfg["spot_trade_ws_url"]),
                               ("trade_perp", s_cfg["perp_trade_ws_url"])))

        for name, url in ws_targets:
            u = urllib.parse.urlparse(url)
            host = u.hostname or ""
            port = u.port or 443
            path = u.path + (f"?{u.query}" if u.query else "")
            try:
                ctx = ssl.create_default_context()
                with socket.create_connection((host, port), timeout=5) as sock:
                    with ctx.wrap_socket(sock, server_hostname=host) as ssock:
                        key = base64.b64encode(os.urandom(16)).decode()
                        req = (
                            f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
                            f"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
                        )
                        ssock.sendall(req.encode())
                        ssock.settimeout(4.0)
                        data = ssock.recv(2048)
                        head = data.split(b"\r\n\r\n", 1)[0].decode("utf-8", "replace").splitlines()[0]
                        ok = "101" in head
                        results["ws"][name] = {"ok": ok, "status": head}
                        if not ok:
                            results["ok"] = False
            except Exception as e:
                results["ws"][name] = {"ok": False, "error": f"{type(e).__name__}: {e}"}
                results["ok"] = False

        rest_checks = [
            ("fapi_oi_usdt", lambda: self.fapi.get("/fapi/v1/openInterest", {"symbol": "BTCUSDT"})),
            ("fapi_oi_usdc", lambda: self.fapi.get("/fapi/v1/openInterest", {"symbol": "BTCUSDC"})),
            ("fapi_premium", lambda: self.fapi.get("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"})),
            ("dapi_oi_coinm", lambda: self.dapi.get("/dapi/v1/openInterest", {"symbol": "BTCUSD_PERP"})),
            ("dapi_premium", lambda: self.dapi.get("/dapi/v1/premiumIndex", {"symbol": "BTCUSD_PERP"})),
            ("spot_klines", lambda: self.spot.get("/api/v3/klines", {"symbol": "BTCUSDT", "interval": "1m", "limit": 2})),
            ("binance_spot_book", lambda: self.spot.get("/api/v3/ticker/bookTicker", {"symbol": "BTCUSDT"})),
        ]
        if s_cfg.get("bybit_enabled", True):
            rest_checks.append(("bybit_lin_tk", lambda: self.bybit.get("/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})))
            rest_checks.append(("bybit_inv_tk", lambda: self.bybit.get("/v5/market/tickers", {"category": "inverse", "symbol": "BTCUSD"})))
        if s_cfg.get("okx_enabled", True):
            rest_checks.append(("okx_oi_usdt", lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USDT"})))
            rest_checks.append(("okx_oi_usd", lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USD"})))
        if s_cfg.get("coinbase_enabled", True):
            rest_checks.append(("coinbase_tk", lambda: self.coinbase.get("/products/BTC-USD/ticker")))
            rest_checks.append(("binance_spot_trade", lambda: self.spot.get("/api/v3/trades", {"symbol": "BTCUSDT", "limit": 1})))

        for name, fn in rest_checks:
            try:
                payload = fn()
                results["rest"][name] = {"ok": True, "sample_type": type(payload).__name__}
            except Exception as e:
                results["rest"][name] = {"ok": False, "error": str(e)}
                results["ok"] = False

        return results

    def _make_storm_guard(self) -> _WsStormGuard:
        sf = self.cfg.get("safety", {})
        return _WsStormGuard(
            max_reconnects_10m=int(sf.get("ws_max_reconnects_10m", 8)),
            cooldown_s=float(sf.get("ws_storm_cooldown_seconds", 120)),
        )

    async def ws_stream_loop(
        self, name: str, url: str, forced_venue: str | None, on_liq, on_first_connect=None
    ) -> None:
        try:
            import websockets
        except ImportError:
            log.error("缺少依赖: pip install websockets")
            raise SystemExit(1)

        backoff = 1.0
        notified = False
        guard = self._make_storm_guard()
        while True:
            try:
                log.info("[%s] connecting %s", name, url)
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_queue=1024) as ws:
                    log.info("[%s] connected", name)
                    backoff = 1.0
                    if not notified:
                        notified = True
                        if on_first_connect is not None:
                            try:
                                on_first_connect()
                            except Exception:
                                log.exception("[%s] on_first_connect failed", name)
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=45)
                        try:
                            handle_ws_message(raw, forced_venue, self.state, on_liq, name=name)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed by server, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)
            finally:
                self.state.feed_health.down(name)
                if name in ("trade_spot", "trade_perp"):
                    self.state.trade_tapes[forced_venue].reset()

            storm_wait = guard.record_disconnect()
            wait_s = storm_wait if storm_wait > 0 else (backoff + random.uniform(0.0, 2.0))
            if storm_wait > 0:
                log.warning("[%s] reconnect storm guard -> cooling down %.0fs", name, wait_s)
            else:
                log.info("[%s] reconnecting in %.1fs", name, wait_s)
            await asyncio.sleep(wait_s)
            backoff = min(backoff * 2, 60.0)

    async def ws_bybit_loop(self, name: str, url: str, topic: str, on_liq) -> None:
        try:
            import websockets
        except ImportError:
            return

        backoff = 1.0
        guard = self._make_storm_guard()
        while True:
            ping_task: asyncio.Task | None = None
            try:
                log.info("[%s] connecting %s", name, url)
                async with websockets.connect(url, ping_interval=None, max_queue=1024) as ws:
                    await ws.send(json.dumps({"op": "subscribe", "args": [topic]}))
                    log.info("[%s] connected (%s)", name, topic)
                    backoff = 1.0

                    async def _keepalive() -> None:
                        while True:
                            await asyncio.sleep(20.0)
                            await ws.send(json.dumps({"op": "ping"}))

                    ping_task = asyncio.create_task(_keepalive())
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=50)
                        try:
                            msg = json.loads(raw)
                            if msg.get("op") == "subscribe":
                                if msg.get("success") is not True:
                                    log.warning("[%s] subscription failed: %s", name, msg.get("ret_msg"))
                                    break
                                self.state.feed_health.ready(name)
                            elif msg.get("op") in ("ping", "pong"):
                                self.state.feed_health.seen(name, time.time())
                            for liq in parse_bybit_liquidations(msg):
                                self.state.last_ws_ts = time.time()
                                self.state.feed_health.ready(name, liq.arrival)
                                self.state.feed_health.seen(name, liq.arrival, liq.ts or None, liquidation=True)
                                on_liq(liq)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)
            finally:
                self.state.feed_health.down(name)
                if ping_task is not None:
                    ping_task.cancel()
                    await asyncio.gather(ping_task, return_exceptions=True)

            storm_wait = guard.record_disconnect()
            wait_s = storm_wait if storm_wait > 0 else (backoff + random.uniform(0.0, 2.0))
            if storm_wait > 0:
                log.warning("[%s] reconnect storm guard -> cooling down %.0fs", name, wait_s)
            else:
                log.info("[%s] reconnecting in %.1fs", name, wait_s)
            await asyncio.sleep(wait_s)
            backoff = min(backoff * 2, 60.0)

    async def ws_okx_loop(self, name: str, url: str, on_liq) -> None:
        try:
            import websockets
        except ImportError:
            return

        backoff = 1.0
        guard = self._make_storm_guard()
        sub_msg = json.dumps({"op": "subscribe", "args": [{"channel": "liquidation-orders", "instType": "SWAP"}]})
        while True:
            ping_task: asyncio.Task | None = None
            try:
                log.info("[%s] connecting %s", name, url)
                async with websockets.connect(url, ping_interval=None, max_queue=1024) as ws:
                    await ws.send(sub_msg)
                    log.info("[%s] connected (liquidation-orders SWAP)", name)
                    backoff = 1.0

                    async def _keepalive() -> None:
                        while True:
                            await asyncio.sleep(25.0)
                            await ws.send("ping")

                    ping_task = asyncio.create_task(_keepalive())
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=55)
                        if raw == "pong" or raw == b"pong":
                            self.state.feed_health.seen(name, time.time())
                            continue
                        try:
                            msg = json.loads(raw)
                            if msg.get("event") == "subscribe":
                                self.state.feed_health.ready(name)
                            elif msg.get("event") == "error":
                                log.warning("[%s] subscription failed: %s", name, msg.get("code"))
                                break
                            for liq in parse_okx_liquidations(msg):
                                self.state.last_ws_ts = time.time()
                                self.state.feed_health.ready(name, liq.arrival)
                                self.state.feed_health.seen(name, liq.arrival, liq.ts or None, liquidation=True)
                                on_liq(liq)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)
            finally:
                self.state.feed_health.down(name)
                if ping_task is not None:
                    ping_task.cancel()
                    await asyncio.gather(ping_task, return_exceptions=True)

            storm_wait = guard.record_disconnect()
            wait_s = storm_wait if storm_wait > 0 else (backoff + random.uniform(0.0, 2.0))
            if storm_wait > 0:
                log.warning("[%s] reconnect storm guard -> cooling down %.0fs", name, wait_s)
            else:
                log.info("[%s] reconnecting in %.1fs", name, wait_s)
            await asyncio.sleep(wait_s)
            backoff = min(backoff * 2, 60.0)

    async def rest_poll_loop(self, db: Database) -> None:
        loop = asyncio.get_running_loop()
        fast_interval = max(15.0, float(self.cfg["source"].get("poll_interval_seconds", 60)))
        ls_interval = max(60.0, float(self.cfg["source"].get("ls_poll_interval_seconds", 300)))
        last_ls = time.time()
        last_saved_min = -1

        while True:
            await asyncio.sleep(fast_interval)
            try:
                await loop.run_in_executor(None, self.poll_fast, 10.0)
                now = time.time()
                if now - last_ls >= ls_interval:
                    await loop.run_in_executor(None, self.poll_ls)
                    last_ls = now

                cur_min_ts = (int(now) // 60) * 60
                if cur_min_ts > last_saved_min:
                    row = self.state.to_metric_row(cur_min_ts)
                    # Store completed flows separately from the current REST sample.
                    first = max(cur_min_ts - 960 * 60,
                                (last_saved_min if last_saved_min >= 0 else cur_min_ts - 60) - 60)
                    completed = []
                    for minute in range(first, cur_min_ts, 60):
                        flows = self.state.klines.minute_snapshot(minute // 60, closed_only=True)
                        if any(v is not None for v in flows.values()):
                            completed.append({"minute_ts": minute, **flows})
                    db.upsert_metrics_bulk([row, *completed])
                    last_saved_min = cur_min_ts
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("rest_poll_loop error")
