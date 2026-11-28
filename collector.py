"""btctrace - 多交易所 BTC 采集层（Binance + Bybit + OKX + Coinbase）与防 IP 被 Ban 安全网。"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from config import is_btc_symbol, is_coin_m, market_of
from database import Database

log = logging.getLogger("btctrace")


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
    ts_ms = o.get("T") or msg.get("E")
    ts = ts_ms / 1000.0 if ts_ms else now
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
        ts_ms = d.get("T") or msg.get("ts")
        ts = float(ts_ms) / 1000.0 if ts_ms else now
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
            ts_ms = det.get("ts") or item.get("ts")
            ts = float(ts_ms) / 1000.0 if ts_ms else now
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
    return venue, Bar1m(minute_idx, o, h, l, c, vol_usd, taker_buy_usd, delta_usd)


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
            bucket[bar.minute_idx] = bar
            if len(bucket) > self.max_minutes + 20:
                cutoff = bar.minute_idx - self.max_minutes
                for k in [idx for idx in bucket if idx < cutoff]:
                    del bucket[k]

    def get_bar(self, venue: str, minute_idx: int) -> Bar1m | None:
        with self._lock:
            return self.bars.get(venue, {}).get(minute_idx)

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
            spot_bars = [b for idx, b in self.bars["SPOT"].items() if idx <= max_idx and (idx + 1) * 60 > start_ts]
            usdt_bars = [b for idx, b in self.bars["USDT"].items() if idx <= max_idx and (idx + 1) * 60 > start_ts]
            usdc_bars = [b for idx, b in self.bars["USDC"].items() if idx <= max_idx and (idx + 1) * 60 > start_ts]
            coinm_bars = [b for idx, b in self.bars["COINM"].items() if idx <= max_idx and (idx + 1) * 60 > start_ts]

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
            "price_high": price_high,
            "price_low": price_low,
            "price_change_pct": price_chg,
            "spot_change_pct": spot_chg,
            "range_pct": range_pct,
            "spot_bars": len(spot_bars),
            "perp_bars": len(usdt_bars),
        }

    def minute_snapshot(self, minute_idx: int) -> dict:
        with self._lock:
            spot = self.bars["SPOT"].get(minute_idx)
            usdt = self.bars["USDT"].get(minute_idx)
            usdc = self.bars["USDC"].get(minute_idx)
            coinm = self.bars["COINM"].get(minute_idx)
        perp_bars = [b for b in (usdt, usdc, coinm) if b is not None]
        return {
            "spot_close": spot.close if spot else None,
            "spot_vol_usd": spot.vol_usd if spot else None,
            "spot_delta_usd": spot.delta_usd if spot else None,
            "perp_vol_usd": sum(b.vol_usd for b in perp_bars) if perp_bars else None,
            "perp_delta_usd": sum(b.delta_usd for b in perp_bars) if perp_bars else None,
        }


class MarketState:
    """线程安全的多所 BTC 实时状态容器（Binance 基准价格 + 三所合并 OI + Coinbase 现货溢价）。"""

    def __init__(self, max_kline_minutes: int = 960) -> None:
        self._lock = threading.RLock()
        self.klines = KlineStore(max_minutes=max_kline_minutes)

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

    def record_cb_premium(self, ts: float, cb_price: float, bn_spot_price: float | None) -> float | None:
        with self._lock:
            self.coinbase_price = cb_price
            if bn_spot_price and bn_spot_price > 0 and cb_price > 0:
                prem = (cb_price / bn_spot_price - 1.0) * 100.0
                self.coinbase_premium_pct = prem
                if not self.cb_premium_history or ts >= self.cb_premium_history[-1][0]:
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
            if not vals:
                return self.coinbase_premium_pct
            return sum(vals) / len(vals)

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
            if oi_usdt is not None:
                self.oi_usdt_btc = oi_usdt
            if oi_usdc is not None:
                self.oi_usdc_btc = oi_usdc
            if oi_coinm is not None:
                self.oi_coinm_btc = oi_coinm
            if oi_bn is not None:
                self.oi_total_btc = oi_bn
                self.oi_binance_btc = oi_bn

            if oi_bybit_usdt is not None:
                self.oi_bybit_usdt_btc = oi_bybit_usdt
            if oi_bybit_coinm is not None:
                self.oi_bybit_coinm_btc = oi_bybit_coinm
            if oi_bb is not None:
                self.oi_bybit_btc = oi_bb

            if oi_okx_usdt is not None:
                self.oi_okx_usdt_btc = oi_okx_usdt
            if oi_okx_coinm is not None:
                self.oi_okx_coinm_btc = oi_okx_coinm
            if oi_ox is not None:
                self.oi_okx_btc = oi_ox

            avail = [v for v in (self.oi_binance_btc, self.oi_bybit_btc, self.oi_okx_btc) if v is not None]
            self.oi_global_btc = sum(avail) if avail else None
            self.last_oi_ts = max(self.last_oi_ts, ts)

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

    def oi_7d_percentile(self, current_oi: float | None = None) -> float | None:
        with self._lock:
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
        k_snap = self.klines.minute_snapshot(minute_ts // 60)
        with self._lock:
            return {
                "minute_ts": minute_ts,
                "spot_close": k_snap["spot_close"],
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
                "spot_vol_usd": k_snap["spot_vol_usd"],
                "spot_delta_usd": k_snap["spot_delta_usd"],
                "perp_vol_usd": k_snap["perp_vol_usd"],
                "perp_delta_usd": k_snap["perp_delta_usd"],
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
                "coinbase_premium_pct": self.coinbase_premium_pct,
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
def handle_ws_message(raw: str | bytes, forced_venue: str | None, state: MarketState, on_liq) -> None:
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
                on_liq(liq)
        elif ev_type == "kline":
            parsed = parse_kline_ws(m, forced_venue=forced_venue)
            if parsed:
                venue, bar = parsed
                state.klines.upsert(venue, bar)
                state.last_ws_ts = now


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

            res: dict = {}
            errors: list[str] = []
            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = {k: pool.submit(fn) for k, fn in tasks.items()}
                for k, fut in futs.items():
                    try:
                        res[k] = fut.result()
                    except Exception as e:
                        errors.append(f"{k}:{e}")

            if errors:
                log.debug("poll_fast partial errors: %s", "; ".join(errors[:6]))

            ts_now = time.time()
            with self.state._lock:
                pu = res.get("prem_usdt")
                if isinstance(pu, dict):
                    mk = float(pu.get("markPrice") or 0)
                    ix = float(pu.get("indexPrice") or 0)
                    fr = pu.get("lastFundingRate")
                    if mk > 0:
                        self.state.usdt_mark = mk
                    if ix > 0:
                        self.state.usdt_index = ix
                    if mk > 0 and ix > 0:
                        self.state.usdt_basis_pct = (mk / ix - 1.0) * 100.0
                    if fr not in (None, ""):
                        self.state.usdt_funding_pct = float(fr) * 100.0

                pc = res.get("prem_coinm")
                if isinstance(pc, list):
                    pc = pc[0] if pc else {}
                if isinstance(pc, dict) and pc:
                    mk = float(pc.get("markPrice") or 0)
                    ix = float(pc.get("indexPrice") or 0)
                    fr = pc.get("lastFundingRate")
                    if mk > 0:
                        self.state.coinm_mark = mk
                    if ix > 0:
                        self.state.coinm_index = ix
                    if mk > 0 and ix > 0:
                        self.state.coinm_basis_pct = (mk / ix - 1.0) * 100.0
                    if fr not in (None, ""):
                        self.state.coinm_funding_pct = float(fr) * 100.0

                ref_price = (
                    self.state.coinm_mark
                    or self.state.usdt_index
                    or self.state.usdt_mark
                    or self.state.klines.latest_price()
                )
                oi_u = float(res["oi_usdt"]["openInterest"]) if "oi_usdt" in res else None
                oi_uc = float(res["oi_usdc"]["openInterest"]) if "oi_usdc" in res else None
                oi_cm = (
                    float(res["oi_coinm"]["openInterest"]) * 100.0 / ref_price
                    if ("oi_coinm" in res and ref_price and ref_price > 0)
                    else None
                )

                # Bybit
                oi_bb_u = oi_bb_cm = None
                bb_lin = (res.get("bb_lin") or {}).get("result", {}).get("list") or []
                if bb_lin:
                    tk = bb_lin[0]
                    if tk.get("openInterest") not in (None, ""):
                        oi_bb_u = float(tk["openInterest"])
                    if tk.get("fundingRate") not in (None, ""):
                        self.state.bybit_funding_pct = float(tk["fundingRate"]) * 100.0
                bb_inv = (res.get("bb_inv") or {}).get("result", {}).get("list") or []
                if bb_inv:
                    tk = bb_inv[0]
                    if tk.get("openInterestValue") not in (None, ""):
                        oi_bb_cm = float(tk["openInterestValue"])
                    if tk.get("fundingRate") not in (None, ""):
                        self.state.bybit_coinm_funding_pct = float(tk["fundingRate"]) * 100.0

                # OKX
                oi_ox_u = oi_ox_cm = None
                ox_u_list = (res.get("ox_oi_u") or {}).get("data") or []
                if ox_u_list and ox_u_list[0].get("oiCcy") not in (None, ""):
                    oi_ox_u = float(ox_u_list[0]["oiCcy"])
                ox_c_list = (res.get("ox_oi_c") or {}).get("data") or []
                if ox_c_list and ox_c_list[0].get("oiCcy") not in (None, ""):
                    oi_ox_cm = float(ox_c_list[0]["oiCcy"])
                ox_fr_list = (res.get("ox_fr") or {}).get("data") or []
                if ox_fr_list and ox_fr_list[0].get("fundingRate") not in (None, ""):
                    self.state.okx_funding_pct = float(ox_fr_list[0]["fundingRate"]) * 100.0

                # Coinbase 现货溢价（锚定 Binance SPOT 价格，若暂无 SPOT 则回退 Binance Index）
                cb_tk = res.get("cb_tk")
                if isinstance(cb_tk, dict) and cb_tk.get("price"):
                    cb_p = float(cb_tk["price"])
                    bn_spot = self.state.klines.latest_price("SPOT") or self.state.usdt_index or self.state.usdt_mark
                    self.state.record_cb_premium(ts_now, cb_p, bn_spot)

            self.state.record_oi_snapshot(
                ts_now,
                oi_u,
                oi_uc,
                oi_cm,
                oi_bybit_usdt=oi_bb_u,
                oi_bybit_coinm=oi_bb_cm,
                oi_okx_usdt=oi_ox_u,
                oi_okx_coinm=oi_ox_cm,
            )
            if res:
                self._last_fast_ts = ts_now
                return True
            return False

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
                        rec.setdefault("usdt_mark", bar.close)
                    elif venue == "COINM":
                        rec.setdefault("coinm_mark", bar.close)

        # 2) 回填 Coinbase 近 350 分钟 1m 溢价
        cb_rows = raw.get("cb_candles")
        if isinstance(cb_rows, list):
            for c in sorted(cb_rows, key=lambda x: x[0]):
                try:
                    t_sec, cb_close = int(c[0]), float(c[4])
                except (IndexError, TypeError, ValueError):
                    continue
                m_idx = t_sec // 60
                bn_p = spot_closes.get(m_idx)
                prem = self.state.record_cb_premium(float(t_sec), cb_close, bn_p)
                if prem is not None:
                    m_ts = m_idx * 60
                    rec = db_minutes.setdefault(m_ts, {"minute_ts": m_ts})
                    rec["coinbase_price"] = cb_close
                    rec["coinbase_premium_pct"] = prem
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

        bb_u_map = {
            int(r["timestamp"]) // 3600000: float(r["openInterest"])
            for r in ((raw.get("bb_oi_h_u") or {}).get("result", {}).get("list") or [])
        }
        bb_c_usd_map = {
            int(r["timestamp"]) // 3600000: float(r["openInterest"])
            for r in ((raw.get("bb_oi_h_c") or {}).get("result", {}).get("list") or [])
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

        all_hrs = sorted(set(u_map) | set(bb_u_map) | set(ox_u_map))
        oi_points: list[tuple] = []
        fallback_px = self.state.klines.latest_price() or 60_000.0
        for hr in all_hrs:
            bn_tot = (u_map[hr] + uc_map[hr] + cm_map[hr]) if (hr in u_map and hr in uc_map and hr in cm_map) else None
            px = bn_px_hr.get(hr) or fallback_px
            bb_tot = (bb_u_map[hr] + (bb_c_usd_map[hr] / px)) if (hr in bb_u_map and hr in bb_c_usd_map and px > 0) else None
            ox_tot = (ox_u_map[hr] + ox_c_map[hr]) if (hr in ox_u_map and hr in ox_c_map) else None
            if any(v is not None for v in (bn_tot, bb_tot, ox_tot)):
                oi_points.append((hr, bn_tot, bb_tot, ox_tot))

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
        ]
        if s_cfg.get("bybit_enabled", True):
            rest_checks.append(("bybit_lin_tk", lambda: self.bybit.get("/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})))
            rest_checks.append(("bybit_inv_tk", lambda: self.bybit.get("/v5/market/tickers", {"category": "inverse", "symbol": "BTCUSD"})))
        if s_cfg.get("okx_enabled", True):
            rest_checks.append(("okx_oi_usdt", lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USDT"})))
            rest_checks.append(("okx_oi_usd", lambda: self.okx.get("/api/v5/public/open-interest", {"instType": "SWAP", "uly": "BTC-USD"})))
        if s_cfg.get("coinbase_enabled", True):
            rest_checks.append(("coinbase_tk", lambda: self.coinbase.get("/products/BTC-USD/ticker")))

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
                    async for raw in ws:
                        try:
                            handle_ws_message(raw, forced_venue, self.state, on_liq)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed by server, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)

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
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                            for liq in parse_bybit_liquidations(msg):
                                self.state.last_ws_ts = time.time()
                                on_liq(liq)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)
            finally:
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
                    async for raw in ws:
                        if raw == "pong" or raw == b"pong":
                            continue
                        try:
                            msg = json.loads(raw)
                            for liq in parse_okx_liquidations(msg):
                                self.state.last_ws_ts = time.time()
                                on_liq(liq)
                        except Exception:
                            log.exception("[%s] bad message skipped", name)
                log.warning("[%s] connection closed, reconnecting", name)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("[%s] ws error: %s: %s", name, type(e).__name__, e)
            finally:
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
                    db.upsert_metric_1m(row)
                    last_saved_min = cur_min_ts
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("rest_poll_loop error")
