"""btctrace - BTC 量化分析引擎与脉冲检测器。

核心模块：
1. compute_price_cluster : 统计强平单价格密集区（支撑/阻力真空带）
2. evaluate_exhaustion   : 计算 0~100 接针衰竭评分（ΔOI + 现货 CVD + 基差 + 币本位占比 + 情绪）
3. compute_magnet_bands  : 历史多空强平分侧聚类 → 上方空/下方多参考磁力带
4. evaluate_precursor    : 触发前暖机前兆分（0~1）
5. evaluate_flush_quality: 收口出清质量研判（开→收演变）
6. build_bedtime_checkup : 01:00 睡前「挂树风险体检」
7. build_morning_report  : 07:00 晨间「夜间复盘与拆对冲指南」
8. BtcPulseDetector      : BTC 专属滑动窗口脉冲检测
"""
from __future__ import annotations

import asyncio
import heapq
import json
import logging
import math
import time
from collections import Counter, deque
from typing import Sequence

from collector import (
    LIQUIDATION_CLOCK_SKEW_SECONDS,
    LS_FIELDS,
    QUOTE_FIELDS,
    ContractOI,
    Liq,
    MarketCollector,
    MarketState,
    liquidation_time_issue,
)
from config import (
    PARAM_SPEC_MAP,
    RETIRED_PARAM_ALIASES,
    fmt_net_usd,
    fmt_param_value,
    fmt_usd,
    parse_param_value,
)
from database import Database
from market_feeds import liquidation_feeds, trade_windows

log = logging.getLogger("btctrace")


def _clamp01(x: float) -> float:
    return max(0.0, min(1.0, x))


# 绿色徽章与真出清共用：可比 OI 至少下降这么多（百分数）才算出清成立。
OI_FLUSH_PCT = 0.15


def _oi_dimension(oi_change_pct: float | None, oi_flush_full: float, oi_build_warn: float) -> tuple[float, bool]:
    if oi_change_pct is None:
        return 0.0, False
    if oi_change_pct < 0:
        return 35.0 * _clamp01((-oi_change_pct) / max(0.05, oi_flush_full)), False
    if oi_change_pct >= oi_build_warn:
        return 0.0, True
    return 5.0 * (1.0 - oi_change_pct / max(0.01, oi_build_warn)), False


def _funding_points(funding: float | None, *, negative: bool) -> float:
    """费率绝对值超过 0.01% 才计分，0.04% 满分。多单看负费率，空单看正费率。"""
    if funding is None:
        return 0.0
    magnitude = -funding if negative else funding
    if magnitude <= 0.01:
        return 0.0
    return 8.0 * _clamp01((magnitude - 0.01) / 0.03)


def _exhaustion_verdict(
    score: float,
    oi_change_pct: float | None,
    trend_warning: bool,
    spot_dump_warning: bool,
    spot_flow_warning: bool,
    cb_dump_warning: bool,
    cb_prem: float | None,
    dominant: str,
) -> tuple[str, str, str]:
    if trend_warning or spot_dump_warning:
        evidence = []
        if trend_warning and oi_change_pct is not None:
            evidence.append(f"同口径 OI 增加 {oi_change_pct:+.2f}%")
        if spot_flow_warning:
            evidence.append("Binance 现货净卖偏强" if dominant == "LONG" else "Binance 现货净买偏强")
        if cb_dump_warning and cb_prem is not None:
            evidence.append(f"Coinbase 溢价 {cb_prem:+.3f}%")
        if not trend_warning:
            if oi_change_pct is None:
                evidence.append("OI 缺样")
            elif oi_change_pct < 0:
                evidence.append(f"可比 OI 下降 {abs(oi_change_pct):.2f}%，现货或溢价仍顺势")
            else:
                evidence.append("OI 未达到增仓阈值")
        return "trend_danger", "🔴 逆势反转证据弱", " · ".join(evidence)
    if score >= 65.0 and oi_change_pct is not None and oi_change_pct <= -OI_FLUSH_PCT:
        return (
            "reversal_watch",
            "🟢 可比持仓回落",
            "可比 OI 回落且有其他出清证据，后续观察本次强平区是否守住。",
        )
    return (
        "neutral",
        "🟡 出清证据有限",
        "出清证据尚不充分（可能为局部扫损或现货态度不明），建议多看少动，等待二次回踩确认。",
    )


# --------------------------------------------------------------------------
# 1. 强平价格密集区计算
# --------------------------------------------------------------------------
def compute_price_cluster(liqs: Sequence, bin_usd: float = 50.0) -> dict:
    """将强平单按 bin_usd 分桶，寻找成交额最集中的连续 3 桶窗口（窄幅真实价位边界）。"""
    items = []
    for x in liqs:
        price = float(x["price"] if isinstance(x, dict) or hasattr(x, "keys") else x.price)
        usd = float(x["notional_usd"] if isinstance(x, dict) or hasattr(x, "keys") else x.notional_usd)
        if price > 0 and usd > 0:
            items.append((price, usd))

    if not items:
        return {
            "price_low": None,
            "price_high": None,
            "vwap_price": None,
            "cluster_low": None,
            "cluster_high": None,
            "cluster_usd": 0.0,
            "cluster_share_pct": 0.0,
            "top_bins": [],
        }

    step = max(1.0, float(bin_usd))
    total_usd = sum(u for _, u in items)
    price_low = min(p for p, _ in items)
    price_high = max(p for p, _ in items)
    vwap = sum(p * u for p, u in items) / total_usd

    bins: dict[int, float] = {}
    counts: dict[int, int] = {}
    for p, u in items:
        b = int(math.floor(p / step))
        bins[b] = bins.get(b, 0.0) + u
        counts[b] = counts.get(b, 0) + 1

    cand_starts = {b + d for b in bins for d in (-2, -1, 0)}
    best_start = max(
        cand_starts,
        key=lambda s: (
            bins.get(s, 0.0) + bins.get(s + 1, 0.0) + bins.get(s + 2, 0.0),
            bins.get(s + 1, 0.0),
        ),
    )
    win_bins = {best_start, best_start + 1, best_start + 2}
    in_cluster = [(p, u) for p, u in items if int(math.floor(p / step)) in win_bins]
    cluster_usd = sum(u for _, u in in_cluster)
    cluster_low = min(p for p, _ in in_cluster)
    cluster_high = max(p for p, _ in in_cluster)
    share_pct = 100.0 * cluster_usd / total_usd if total_usd > 0 else 0.0

    top_bins = [
        {
            "bin_low": b * step,
            "bin_high": (b + 1) * step,
            "usd": u,
            "count": counts[b],
        }
        for b, u in sorted(bins.items(), key=lambda kv: kv[1], reverse=True)[:5]
    ]

    return {
        "price_low": price_low,
        "price_high": price_high,
        "vwap_price": vwap,
        "cluster_low": cluster_low,
        "cluster_high": cluster_high,
        "cluster_usd": cluster_usd,
        "cluster_share_pct": share_pct,
        "top_bins": top_bins,
    }


# --------------------------------------------------------------------------
# 2. 接针衰竭度评分 (Exhaustion Score: 0~100)
# --------------------------------------------------------------------------
def evaluate_exhaustion(
    event_summary: dict,
    state: MarketState,
    cfg: dict,
    now_ts: float | None = None,
) -> dict:
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})

    oi_flush_full = float(sc.get("oi_flush_full_pct", 0.8))
    oi_build_warn = float(sc.get("oi_build_warn_pct", 0.15))
    basis_full = float(sc.get("basis_overshoot_pct", 0.06))
    coinm_full_share = float(sc.get("coinm_full_share", 0.15))
    crowded_long = float(sc.get("retail_crowded_long", 2.3))
    crowded_short = float(sc.get("retail_crowded_short", 0.65))
    cb_bull = float(sc.get("cb_premium_bull_pct", 0.03))
    cb_bear = float(sc.get("cb_premium_bear_pct", -0.05))

    total_usd = float(event_summary.get("total_usd") or 0.0)
    long_usd = float(event_summary.get("long_usd") or 0.0)
    short_usd = float(event_summary.get("short_usd") or 0.0)
    coinm_usd = float(event_summary.get("coinm_usd") or 0.0)
    bn_usd = float(event_summary.get("binance_usd") or 0.0)
    bb_usd = float(event_summary.get("bybit_usd") or 0.0)
    ox_usd = float(event_summary.get("okx_usd") or 0.0)
    n_exchanges = int(event_summary.get("n_exchanges") or sum(1 for v in (bn_usd, bb_usd, ox_usd) if v > 0) or 1)
    dominant = event_summary.get("dominant_side") or ("LONG" if long_usd >= short_usd else "SHORT")

    quotes = state.quotes_at(now)
    basis_pct = quotes.get("usdt_basis_pct")
    if basis_pct is None:
        basis_pct = quotes.get("coinm_basis_pct")
    usdt_funding = quotes.get("usdt_funding_pct")
    cb_prem = quotes.get("coinbase_premium_pct")
    global_ls = quotes.get("global_ls_usdt")
    top_ls = quotes.get("top_ls_usdt")

    started_at = float(event_summary.get("oi_anchor_at") or event_summary.get("started_at") or now)
    oi = state.compare_contract_oi(started_at - 15 * 60, now)
    oi_change_pct = oi["change_pct"]

    dim_oi, trend_warning = _oi_dimension(oi_change_pct, oi_flush_full, oi_build_warn)

    # 2) 现货主动承接 (5m Spot CVD) + 期现基差超调 + Coinbase 溢价 (0~30)
    flow_5m = state.klines.window_flow(5, now)
    spot_delta_5m = flow_5m["spot_delta_usd"]
    spot_vol_5m = flow_5m["spot_vol_usd"]
    perp_delta_5m = flow_5m["perp_delta_usd"]
    spot_ratio = (spot_delta_5m / spot_vol_5m) if spot_vol_5m > 0 else 0.0

    basis_score = 0.0
    if basis_pct is not None:
        overshoot = (-basis_pct) if dominant == "LONG" else basis_pct
        basis_score = 15.0 * _clamp01(overshoot / max(0.01, basis_full))

    spot_score = 0.0
    spot_flow_warning = False
    cb_dump_warning = False
    if flow_5m["spot_bars"] > 0:
        if dominant == "LONG":
            if spot_delta_5m > 0:
                spot_score = 15.0 * max(_clamp01(spot_ratio / 0.12), _clamp01(spot_delta_5m / 2_000_000.0))
            elif spot_ratio <= -0.10 or spot_delta_5m <= -1_500_000.0:
                spot_flow_warning = True
        else:
            if spot_delta_5m < 0:
                spot_score = 15.0 * max(_clamp01((-spot_ratio) / 0.12), _clamp01((-spot_delta_5m) / 2_000_000.0))
            elif spot_ratio >= 0.10 or spot_delta_5m >= 1_500_000.0:
                spot_flow_warning = True

    cb_bonus = 0.0
    if cb_prem is not None:
        if dominant == "LONG":
            if cb_prem > 0:
                cb_bonus = 5.0 * _clamp01(cb_prem / max(0.01, cb_bull))
            elif cb_prem <= cb_bear:
                cb_dump_warning = True
        else:
            if cb_prem < 0:
                cb_bonus = 5.0 * _clamp01((-cb_prem) / max(0.01, abs(cb_bear)))
            elif cb_prem >= cb_bull * 1.5:
                cb_dump_warning = True

    spot_dump_warning = spot_flow_warning or cb_dump_warning

    dim_flow_basis = min(30.0, basis_score + spot_score + cb_bonus)

    # 3) 清算成色：只看币本位占比 (0~20)。金额和持续秒数已由触发条件表达。
    coinm_share = (coinm_usd / total_usd) if total_usd > 0 else 0.0
    dim_liq_quality = 20.0 * _clamp01(coinm_share / max(0.01, coinm_full_share))

    # 4) 情绪释放与资金费率极值 (0~15)
    dim_crowding = 0.0
    dim_crowding += _funding_points(usdt_funding, negative=dominant == "LONG")
    if global_ls is not None:
        if dominant == "LONG":
            if global_ls <= 1.0:
                dim_crowding += 7.0 * _clamp01((1.15 - global_ls) / 0.45)
            elif global_ls >= crowded_long and (oi_change_pct is not None and oi_change_pct < 0):
                dim_crowding += 6.0 * _clamp01((global_ls - 1.8) / 1.0)
        elif global_ls >= crowded_long:
            dim_crowding += 7.0 * _clamp01((global_ls - 1.8) / 1.0)
        elif global_ls <= crowded_short and (oi_change_pct is not None and oi_change_pct < 0):
            dim_crowding += 7.0 * _clamp01((crowded_short + 0.15 - global_ls) / 0.45)
    dim_crowding = min(15.0, dim_crowding)

    raw_score = dim_oi + dim_flow_basis + dim_liq_quality + dim_crowding
    if trend_warning:
        score = round(min(45.0, raw_score), 1)
    else:
        score = round(min(100.0, max(0.0, raw_score)), 1)

    exchanges = {"Binance": bn_usd, "Bybit": bb_usd, "OKX": ox_usd}
    resonance_tag = f"观测到 {n_exchanges} 所"
    if total_usd > 0 and max(exchanges.values()) > 0:
        venue = max(exchanges, key=exchanges.__getitem__)
        resonance_tag += f" · {venue} 占 {exchanges[venue] / total_usd:.0%}"

    verdict, badge, advice = _exhaustion_verdict(
        score, oi_change_pct, trend_warning, spot_dump_warning,
        spot_flow_warning, cb_dump_warning, cb_prem, dominant,
    )

    reasons: list[str] = [resonance_tag]
    if oi_change_pct is not None:
        tag = "出清" if oi_change_pct < -0.2 else ("增仓⚠️" if trend_warning else "走平")
        reasons.append(f"全网OI {oi_change_pct:+.2f}%({tag})")
    if basis_pct is not None:
        reasons.append(f"基差 {basis_pct:+.3f}%")
    if cb_prem is not None:
        reasons.append(f"CB溢价 {cb_prem:+.3f}%")
    if flow_5m["spot_bars"] > 0:
        reasons.append(f"现货5m {fmt_net_usd(spot_delta_5m)}")
    if coinm_usd > 0:
        reasons.append(f"币本位占 {coinm_share * 100:.0f}%")

    return {
        "score": score,
        "verdict": verdict,
        "badge": badge,
        "advice": advice,
        "dominant_side": dominant,
        "resonance_tag": resonance_tag,
        "n_exchanges": n_exchanges,
        "binance_usd": bn_usd,
        "bybit_usd": bb_usd,
        "okx_usd": ox_usd,
        "trend_warning": trend_warning,
        "spot_dump_warning": spot_dump_warning,
        "spot_flow_warning": spot_flow_warning,
        "cb_dump_warning": cb_dump_warning,
        "price_now": flow_5m["price_close"],
        "usdt_price_close": flow_5m["usdt_price_close"],
        "ref_oi_btc": oi["start_btc"],
        "cur_oi_btc": oi["end_btc"],
        "oi_change_btc": oi["change_btc"],
        "oi_change_pct": oi_change_pct,
        "oi_evidence": oi,
        "quote_sample_ts": quotes.get("sample_ts"),
        "spot_quote_times": quotes.get("spot_quote_times"),
        "cb_premium_basis": quotes.get("cb_premium_basis"),
        "cb_trade_ts": quotes.get("cb_trade_ts"),
        "bn_spot_trade_ts": quotes.get("bn_spot_trade_ts"),
        "perp_spot_basis_pct": quotes.get("perp_spot_basis_pct"),
        "basis_pct": basis_pct,
        "cb_premium_pct": cb_prem,
        "funding_pct": usdt_funding,
        "spot_delta_5m": spot_delta_5m if flow_5m["spot_bars"] else None,
        "perp_delta_5m": perp_delta_5m if flow_5m["perp_bars"] else None,
        "spot_bars_5m": flow_5m["spot_bars"],
        "perp_bars_5m": flow_5m["perp_bars"],
        "global_ls_usdt": global_ls,
        "top_ls_usdt": top_ls,
        "coinm_share_pct": coinm_share * 100.0,
        "dims": {
            "oi": round(dim_oi, 1),
            "flow_basis": round(dim_flow_basis, 1),
            "liq_quality": round(dim_liq_quality, 1),
            "crowding": round(dim_crowding, 1),
        },
        "reasons": reasons,
    }


# --------------------------------------------------------------------------
# 3. 参考磁力带：历史多空强平分侧聚类（上方空 / 下方多）
# --------------------------------------------------------------------------
def _empty_magnet_side(reason: str = "数据不足") -> dict:
    return {
        "cluster_low": None,
        "cluster_high": None,
        "cluster_usd": 0.0,
        "cluster_share_pct": 0.0,
        "side_usd": 0.0,
        "available": False,
        "reason": reason,
    }


def compute_magnet_bands(
    liqs: Sequence,
    price_now: float | None,
    *,
    bin_usd: float = 50.0,
    min_side_usd: float = 200_000.0,
    event_price_low: float | None = None,
    event_price_high: float | None = None,
) -> dict:
    """用历史强平分侧聚类估计下一扫参考带。

    - 上方空单带：现价（及本针上沿）之上的 SHORT 强平密集区
    - 下方多单带：现价（及本针下沿）之下的 LONG 强平密集区
    故意避开本针已爆区间，避免和「强平密集带」重复。
    """
    if price_now is None or price_now <= 0:
        empty = _empty_magnet_side("无现价")
        return {
            "upper_short": dict(empty),
            "lower_long": dict(empty),
            "price_now": price_now,
            "lookback_used": False,
        }

    above_floor = max(float(price_now), float(event_price_high or price_now))
    below_ceil = min(float(price_now), float(event_price_low or price_now))

    upper_items = []
    lower_items = []
    for x in liqs:
        if isinstance(x, dict) or hasattr(x, "keys"):
            side = str(x["side"])
            price = float(x["price"] or 0)
            usd = float(x["notional_usd"] or 0)
        else:
            side = str(x.side)
            price = float(x.price or 0)
            usd = float(x.notional_usd or 0)
        if price <= 0 or usd <= 0:
            continue
        if side == "SHORT" and price > above_floor:
            upper_items.append(x)
        elif side == "LONG" and price < below_ceil:
            lower_items.append(x)

    def _side_band(items: list, label_empty: str) -> dict:
        side_usd = 0.0
        for x in items:
            if isinstance(x, dict) or hasattr(x, "keys"):
                side_usd += float(x["notional_usd"] or 0)
            else:
                side_usd += float(x.notional_usd or 0)
        if side_usd < float(min_side_usd):
            out = _empty_magnet_side(label_empty if not items else f"样本不足({fmt_usd(side_usd)})")
            out["side_usd"] = side_usd
            return out
        cl = compute_price_cluster(items, bin_usd=bin_usd)
        if cl.get("cluster_low") is None:
            out = _empty_magnet_side(label_empty)
            out["side_usd"] = side_usd
            return out
        return {
            "cluster_low": cl["cluster_low"],
            "cluster_high": cl["cluster_high"],
            "cluster_usd": cl["cluster_usd"],
            "cluster_share_pct": cl["cluster_share_pct"],
            "side_usd": side_usd,
            "available": True,
            "reason": "",
        }

    return {
        "upper_short": _side_band(upper_items, "上方空单样本不足"),
        "lower_long": _side_band(lower_items, "下方多单样本不足"),
        "price_now": float(price_now),
        "above_floor": above_floor,
        "below_ceil": below_ceil,
        "lookback_used": True,
    }


def build_magnet_bands(
    db: Database | None,
    state: MarketState,
    cfg: dict,
    now_ts: float | None = None,
    *,
    event_price_low: float | None = None,
    event_price_high: float | None = None,
    end_ts: float | None = None,
) -> dict:
    """从 SQLite 历史强平拉取并计算参考磁力带。"""
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})
    det = cfg.get("detection", {})
    lookback_h = float(sc.get("magnet_lookback_hours", 6.0))
    min_side = float(sc.get("magnet_min_side_usd", 200_000.0))
    bin_usd = float(det.get("cluster_bin_usd", 50.0))
    price_now = state.current_price()
    cutoff_end = float(end_ts if end_ts is not None else now)
    start_ts = cutoff_end - max(0.25, lookback_h) * 3600.0

    if db is None:
        empty = compute_magnet_bands([], price_now, bin_usd=bin_usd, min_side_usd=min_side)
        empty["lookback_hours"] = lookback_h
        return empty

    rows = _historical_liquidations(db, cfg, start_ts, cutoff_end)
    if end_ts is not None:
        rows = [row for row in rows if row["arrival"] is not None]
    bands = compute_magnet_bands(
        rows,
        price_now,
        bin_usd=bin_usd,
        min_side_usd=min_side,
        event_price_low=event_price_low,
        event_price_high=event_price_high,
    )
    bands["lookback_hours"] = lookback_h
    bands["sample_n"] = len(rows)
    bands["end_ts"] = cutoff_end
    return bands


def _historical_liquidations(db: Database, cfg: dict, start: float, end: float) -> list:
    return [
        row for row in db.get_liquidations_range(start, end)
        if isinstance(row["ts"], (int, float)) and math.isfinite(row["ts"]) and row["ts"] > 0
        and row["side"] in ("LONG", "SHORT")
        and all(isinstance(row[k], (int, float)) and math.isfinite(row[k]) and row[k] > 0
                for k in ("price", "qty_btc", "notional_usd"))
        and (row["exchange"] != "okx" or (
            (row["symbol"], row["market"]) in {("BTC-USD-SWAP", "COINM"),
                                                ("BTC-USDT-SWAP", "USDT"), ("BTC-USDC-SWAP", "USDC")}
            and math.isclose(row["price"] * row["qty_btc"], row["notional_usd"], rel_tol=1e-8)))
        and (row["arrival"] is None or (isinstance(row["arrival"], (int, float))
            and 0 < row["arrival"] <= end and row["ts"] - row["arrival"] <= LIQUIDATION_CLOCK_SKEW_SECONDS
        ))
    ]


# --------------------------------------------------------------------------
# 4. 触发前兆分（脉冲开仓前暖机，0~1）
# --------------------------------------------------------------------------
def evaluate_precursor(
    state: MarketState,
    db: Database | None,
    cfg: dict,
    now_ts: float | None = None,
    *,
    event_started_at: float | None = None,
    dominant_side: str = "LONG",
    markets: Sequence[dict] = (),
) -> dict:
    """Compute precursor evidence using only observations before the first liquidation."""
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})
    lookback = max(2.0, float(sc.get("precursor_lookback_minutes", 10.0)))
    liq_ref = max(50_000.0, float(sc.get("precursor_liq_ref_usd", 500_000.0)))
    oi_scale = max(0.05, float(sc.get("oi_build_warn_pct", 0.15)) * 2.0)
    basis_scale = max(0.01, float(sc.get("basis_overshoot_pct", 0.06)))
    end = min(event_started_at, now) if event_started_at is not None else now
    start = end - lookback * 60
    cutoff = math.nextafter(end, -math.inf)
    direction = -1 if dominant_side == "LONG" else 1
    pre_liq_usd = 0.0
    if db is not None:
        pre_liq_usd = sum(
            row["notional_usd"] for row in _historical_liquidations(db, cfg, start, cutoff)
            if row["arrival"] is not None and row["side"] == dominant_side
        )
    oi = state.compare_contract_oi(start, cutoff)
    quotes = state.quotes_at(cutoff)
    bars = {venue: state.klines.closed_bars(venue, start, end, as_of=cutoff)
            for venue in ("SPOT", "USDT", "USDC", "COINM")}
    min_bars = max(2, math.ceil(lookback * 0.6))
    spot_minutes = len(bars["SPOT"])
    perp_minutes = len({bar.minute_idx for v in ("USDT", "USDC", "COINM") for bar in bars[v]})
    spot = sum(bar.delta_usd for bar in bars["SPOT"])
    perp = sum(bar.delta_usd for venue in ("USDT", "USDC", "COINM") for bar in bars[venue])
    dim_liq = _clamp01(pre_liq_usd / liq_ref)
    dim_oi = _clamp01((oi["change_pct"] or 0.0) / oi_scale)
    dim_flow = _clamp01(direction * (0.35 * spot + 0.65 * perp) / 8_000_000.0)
    basis = quotes.get("usdt_basis_pct")
    cb = quotes.get("coinbase_premium_pct")
    cb_scale = max(0.01, abs(float(sc.get(
        "cb_premium_bear_pct" if direction < 0 else "cb_premium_bull_pct",
        -0.05 if direction < 0 else 0.03,
    ))))
    dim_tape = max(_clamp01(direction * (basis or 0.0) / basis_scale),
                   _clamp01(direction * (cb or 0.0) / cb_scale))
    score = None
    label = "不可评估"
    if oi["markets"] or max(spot_minutes, perp_minutes) >= min_bars:
        score = round(0.35 * dim_liq + 0.30 * dim_oi + 0.20 * dim_flow + 0.15 * dim_tape, 2)
        label = "偏弱铺垫" if score < 0.20 else "中等铺垫" if score < 0.45 else "强铺垫"

    # A candidate needs independent price and OI history for that exact contract.
    oi_by_market = {(m["exchange"], m["symbol"]): m for m in oi["markets"]}
    binance_bars = {"BTCUSDT": "USDT", "BTCUSDC": "USDC", "BTCUSD_PERP": "COINM"}
    candidates = []
    for market in markets:
        exchange, symbol = market["exchange"], market["symbol"]
        venue = binance_bars.get(symbol) if exchange == "binance" else None
        evidence = oi_by_market.get((exchange, symbol))
        series = bars.get(venue, [])
        price_pct = (series[-1].close / series[0].open - 1.0) * 100.0 if (
            len(series) >= min_bars and series[0].open > 0
        ) else None
        funding_key = {"USDT": "usdt_funding_pct", "COINM": "coinm_funding_pct"}.get(venue)
        funding = quotes.get(funding_key)
        candidate = {"exchange": exchange, "symbol": symbol, "price_pct": price_pct,
                     "oi_pct": evidence["change_pct"] if evidence else None, "funding_pct": funding,
                     "score": None}
        if price_pct is not None and evidence is not None:
            candidate["score"] = round(
                0.5 * _clamp01(direction * price_pct / 0.5)
                + 0.3 * _clamp01(evidence["change_pct"] / oi_scale)
                + 0.2 * _clamp01(-direction * (funding or 0.0) / 0.05), 2,
            )
        candidates.append(candidate)
    candidates.sort(key=lambda m: (m["score"] is None, -(m["score"] or 0.0)))
    ranked = [m for m in candidates if m["score"] is not None]
    strongest = ranked[0] if ranked and ranked[0]["score"] >= 0.25 else None
    return {
        "score": score,
        "label": label,
        "hint": "合约前兆样本不足" if not ranked else "无明显合约前兆" if not strongest else "",
        "coverage": {"spot_minutes": spot_minutes, "perp_minutes": perp_minutes,
                     "oi_markets": len(oi["markets"]), "ranked_markets": len(ranked)},
        "start_ts": start, "end_ts": end, "lookback_minutes": lookback,
        "dominant_side": dominant_side, "pre_liq_usd": pre_liq_usd, "oi_change_pct": oi["change_pct"],
        "oi_evidence": oi, "quote_sample_ts": quotes.get("sample_ts"),
        "spot_delta_usd": spot if bars["SPOT"] else None,
        "perp_delta_usd": perp if any(bars[v] for v in ("USDT", "USDC", "COINM")) else None,
        "basis_pct": basis, "cb_premium_pct": cb,
        "dims": {"liq": round(dim_liq, 2), "oi": round(dim_oi, 2),
                 "flow": round(dim_flow, 2), "tape": round(dim_tape, 2)},
        "candidates": candidates, "strongest": strongest,
    }


# --------------------------------------------------------------------------
# 5. 收口出清质量研判（开→收演变）
# --------------------------------------------------------------------------
def _flush_result(
    tag: str, badge: str, note: str, advice: str,
    open_oi, close_oi, open_trend: bool, close_trend: bool, oi_basis: str | None,
) -> dict:
    return {
        "tag": tag, "badge": badge, "note": note, "advice": advice,
        "open_oi_change_pct": open_oi, "close_oi_change_pct": close_oi,
        "open_trend_warning": open_trend, "close_trend_warning": close_trend,
        "oi_basis": oi_basis,
    }


def evaluate_flush_quality(open_snap: dict | None, close_a: dict) -> dict:
    """对比开仓快照与收口分析，给出真/假出清与中途转向等标签。"""
    close_oi = close_a.get("oi_change_pct")
    close_spot = close_a.get("spot_delta_5m")
    close_perp = close_a.get("perp_delta_5m")
    close_trend = bool(close_a.get("trend_warning"))
    close_spot_dump = bool(close_a.get("spot_dump_warning"))
    spot_covered = close_spot is not None and int(close_a.get("spot_bars_5m") or 0) >= 4
    dominant = close_a.get("dominant_side") or "LONG"
    oi_basis = close_a.get("oi_basis")

    open_oi = None
    open_trend = False
    if open_snap:
        open_oi = open_snap.get("oi_change_pct")
        open_trend = bool(open_snap.get("trend_warning"))

    if oi_basis == "unaligned":
        return _flush_result(
            "unaligned", "🟡 出清质量待确认", "开仓与收口的合约样本不一致",
            "开仓与收口的合约样本不一致，不能把两边的持仓变化当成同一次出清。",
            open_oi, close_oi, open_trend, close_trend, oi_basis,
        )

    direction = -1 if dominant == "LONG" else 1
    flow_side = "卖" if dominant == "LONG" else "买"
    spot_aligned = close_spot is not None and direction * close_spot >= 1_000_000.0
    spot_lead = spot_aligned or close_spot_dump
    perp_aligned = close_perp is not None and direction * close_perp >= 3_000_000.0
    oi_flushed = close_oi is not None and close_oi <= -OI_FLUSH_PCT
    oi_building = close_oi is not None and close_oi >= 0.05
    turned = (
        open_oi is not None and close_oi is not None
        and open_oi >= 0.05 and close_oi <= -0.05
    )
    stayed_flat = (
        open_oi is not None and close_oi is not None
        and open_oi >= 0.0 and close_oi >= 0.0
    )

    def flow_note() -> str:
        parts = []
        if close_oi is not None:
            parts.append(f"ΔOI {close_oi:+.2f}%")
        if close_perp is not None:
            parts.append(f"合约5m {fmt_net_usd(close_perp)}")
        if close_spot is not None:
            parts.append(f"现货5m {fmt_net_usd(close_spot)}")
        return " · ".join(parts)

    if oi_building or stayed_flat:
        tag, badge = "fake_flush", "⚠️ 去杠杆不足 · " + (
            f"{flow_side}盘仍在推进" if spot_aligned or perp_aligned else "OI 未明显回落"
        )
        note, advice = flow_note(), "观察强平结束后是否出现去杠杆和价格反转的证据。"
    elif (turned or oi_flushed) and spot_lead:
        tag, badge = "contested_flush", "⚠️ 持仓已降 · 现货仍顺势"
        note, advice = flow_note(), "持仓已回落，但现货仍与强平同向，先不当作出清完成。"
    elif turned and spot_covered and not spot_lead:
        tag, badge = "turned_flush", "🔄 中途转向 · 开增仓→收出清"
        note = f"触发时 ΔOI {open_oi:+.2f}% → 收口 {close_oi:+.2f}%，杠杆已开始净流出"
        advice = "浪潮后半段出现去杠杆迹象，勿用开仓禁区结论一刀切；可观察密集区是否企稳后再评估左侧。"
    elif oi_flushed and spot_covered and not spot_lead and not close_trend:
        tag, badge = "true_flush", "✅ 真出清 · 杠杆回落"
        note = f"收口可比 ΔOI {close_oi:+.2f}%，现货未持续顺势施压"
        advice = "可比 OI 已回落，观察后续价格对强平密集区的复测。"
    else:
        tag, badge = "local_sweep", "🟡 出清质量待确认"
        evidence = ["OI 缺少可比样本" if close_oi is None else f"可比 ΔOI {close_oi:+.2f}%"]
        for market, aligned, net in (("现货", spot_aligned, close_spot), ("合约", perp_aligned, close_perp)):
            if aligned:
                evidence.append(f"{market}5m {fmt_net_usd(net)}")
        note = " · ".join(evidence)
        advice = "等待" + ("回踩" if dominant == "LONG" else "反抽") + "复测。"

    return _flush_result(tag, badge, note, advice, open_oi, close_oi, open_trend, close_trend, oi_basis)


def _open_analysis_snapshot(analysis: dict) -> dict:
    """开仓时冻结关键字段，供收口出清质量对比。"""
    keys = (
        "score",
        "verdict",
        "badge",
        "trend_warning",
        "spot_dump_warning",
        "spot_flow_warning",
        "oi_change_pct",
        "oi_change_btc", "spot_bars_5m", "perp_bars_5m",
        "spot_delta_5m",
        "perp_delta_5m",
        "basis_pct",
        "cb_premium_pct",
        "precursor", "oi_evidence", "quote_sample_ts", "spot_quote_times", "sampled_at", "spread", "rules",
        "sources", "cb_premium_basis", "cb_trade_ts", "bn_spot_trade_ts", "perp_spot_basis_pct",
    )
    return {k: analysis.get(k) for k in keys if k in analysis}


def evaluate_retest(retest: dict, state: MarketState, now: float, *, recovered=()) -> dict | None:
    """Follow a bounce and retest on consecutive, closed Binance BTCUSDT bars."""
    start, deadline = retest["start_ts"], retest["deadline_ts"]
    sign = 1 if retest["side"] == "LONG" else -1
    near = retest["cluster_high"] if sign > 0 else -retest["cluster_low"]
    far = retest["cluster_low"] if sign > 0 else -retest["cluster_high"]
    extreme = sign * retest["extreme"]
    rebound_level = near + abs(near) * retest.get("rebound_bps", 5.0) / 10_000
    bounced_at = None
    result = dict(retest)
    bars = state.klines.closed_bars("USDT", start, min(now, deadline), as_of=now)
    if recovered:
        merged = {b.minute_idx: b for b in recovered
                  if b.closed and start <= b.minute_idx * 60 and (b.minute_idx + 1) * 60 <= min(deadline, now)}
        merged.update((b.minute_idx, b) for b in bars)
        bars = [merged[i] for i in sorted(merged)]
    observed = []
    for index, bar in enumerate(bars, start=int(start // 60)):
        if bar.minute_idx != index:
            break
        ts = (bar.minute_idx + 1) * 60
        close = sign * bar.close
        touch = bar.low if sign > 0 else -bar.high
        observed.append({"end_ts": ts, "low": bar.low, "high": bar.high, "close": bar.close})
        # A minute bar cannot establish the order of a break and recovery within that bar.
        if touch < extreme:
            result.update(status="invalidated", result_ts=ts)
            break
        if bounced_at is not None and touch <= near and close >= far:
            result.update(status="held", result_ts=ts)
            break
        if bounced_at is None and close >= rebound_level:
            bounced_at = ts
    else:
        if len(observed) == int((deadline - start) / 60):
            result.update(status="expired", result_ts=deadline)

    if result["status"] == "pending":
        # A late bar may complete the original interval even after a restart.
        return None
    result.pop("missing_minutes", None)
    result.update(bounced_at=bounced_at, bars=observed)
    return result


RETEST_STATUS_LABELS = {
    "pending": "观察中", "held": "回踩守住", "invalidated": "密集带失守",
    "expired": "窗口结束，未出现有效复测", "insufficient": "分钟行情缺样，无法判定",
    "unavailable": "无 Binance BTCUSDT 同侧价位，未启动复测",
}


def event_retest_label(retest: dict) -> str:
    status = retest.get("status")
    if status == "held":
        return {"SHORT": "反抽受阻", "LONG": "回踩守住"}.get(retest.get("side"), "复测成立，方向未记录")
    if status == "invalidated":
        return {"LONG": "跌破参考低点", "SHORT": "突破参考高点"}.get(retest.get("side"), "密集带失守")
    if status == "pending" and retest.get("missing_minutes"):
        return "分钟行情待补，暂不能判定"
    if status == "unavailable" and retest.get("reason") == "同侧价位样本不足":
        return "同侧价位样本不足，未启动复测"
    return RETEST_STATUS_LABELS.get(status, "复测状态未知")


def _apply_aligned_oi_score(analysis: dict, cfg: dict) -> None:
    """用对齐后的 OI 重算 OI 分和徽章，其余维度保持收口时的结果。"""
    sc = cfg.get("scoring", {})
    dim_oi, trend = _oi_dimension(
        analysis.get("oi_change_pct"),
        float(sc.get("oi_flush_full_pct", 0.8)),
        float(sc.get("oi_build_warn_pct", 0.15)),
    )
    dims = dict(analysis.get("dims") or {})
    dims["oi"] = round(dim_oi, 1)
    raw = sum(float(dims.get(key) or 0.0) for key in ("oi", "flow_basis", "liq_quality", "crowding"))
    score = round(min(45.0, raw) if trend else min(100.0, max(0.0, raw)), 1)
    verdict, badge, advice = _exhaustion_verdict(
        score, analysis.get("oi_change_pct"), trend,
        bool(analysis.get("spot_dump_warning")), bool(analysis.get("spot_flow_warning")),
        bool(analysis.get("cb_dump_warning")), analysis.get("cb_premium_pct"),
        analysis.get("dominant_side") or "LONG",
    )
    analysis.update(score=score, trend_warning=trend, verdict=verdict, badge=badge, advice=advice, dims=dims)


def _align_close_oi(open_snapshot: dict | None, analysis: dict) -> tuple[dict | None, dict]:
    """把开仓、收口持仓收成同一组合约。返回出清用的开仓快照，以及要写回收口分析的字段。"""
    open_evidence = (open_snapshot or {}).get("oi_evidence") or {}
    open_market_rows = open_evidence.get("markets") or []
    if not open_market_rows:
        return open_snapshot, {"oi_basis": "close_only"}
    close_evidence = analysis.get("oi_evidence") or {}
    open_markets = {(m["exchange"], m["symbol"]): m for m in open_market_rows}
    common = []
    for market in close_evidence.get("markets") or []:
        key = (market["exchange"], market["symbol"])
        previous = open_markets.get(key)
        if (previous and previous.get("unit") == market.get("unit")
                and previous.get("start_received_at") == market.get("start_received_at")):
            common.append((previous, market))
    if not common:
        return open_snapshot, {"oi_basis": "unaligned"}
    base = sum(previous["start_btc"] for previous, _ in common)
    if base <= 0:
        return open_snapshot, {"oi_basis": "unaligned"}
    open_end = sum(previous["end_btc"] for previous, _ in common)
    close_end = sum(market["end_btc"] for _, market in common)
    open_pct = (open_end / base - 1.0) * 100.0
    close_pct = (close_end / base - 1.0) * 100.0
    markets = []
    for previous, market in common:
        start_btc = previous["start_btc"]
        markets.append({
            **market, "start_btc": start_btc, "end_btc": market["end_btc"],
            "change_pct": (market["end_btc"] / start_btc - 1.0) * 100.0 if start_btc else None,
        })
    evidence = {
        **close_evidence, "markets": markets, "start_btc": base, "end_btc": close_end,
        "change_btc": close_end - base, "change_pct": close_pct,
        "start_ts": max(item["start_received_at"] for item in markets),
        "end_ts": max(item["end_received_at"] for item in markets),
    }
    flush_open = {**(open_snapshot or {}), "oi_change_pct": open_pct}
    return flush_open, {
        "oi_basis": "aligned", "oi_change_pct": close_pct, "oi_change_btc": close_end - base,
        "ref_oi_btc": base, "cur_oi_btc": close_end, "oi_evidence": evidence,
    }


def enrich_pulse_analysis(
    event_summary: dict,
    state: MarketState,
    cfg: dict,
    *,
    db: Database | None = None,
    now_ts: float | None = None,
    phase: str = "open",
    open_snapshot: dict | None = None,
    event_price_low: float | None = None,
    event_price_high: float | None = None,
) -> dict:
    """统一组装脉冲开/收口分析：衰竭分 + 磁力带 + 前兆 +（收口）出清质量。"""
    now = time.time() if now_ts is None else now_ts
    analysis = evaluate_exhaustion(
        event_summary,
        state,
        cfg,
        now_ts=now,
    )
    analysis["sampled_at"] = now
    analysis["sources"] = state.feed_health.snapshot()
    analysis["spread"] = event_summary.get("spread", [])
    analysis["rules"] = {
        "version": 5,
        "scoring": dict(cfg.get("scoring", {})),
        "detection": dict(cfg.get("detection", {})),
    }

    anchor = float(event_summary.get("oi_anchor_at") or event_summary.get("started_at") or now)
    magnets = build_magnet_bands(
        db,
        state,
        cfg,
        now_ts=now,
        event_price_low=event_price_low,
        event_price_high=event_price_high,
        end_ts=math.nextafter(anchor, -math.inf),
    )
    analysis["magnets"] = magnets

    if phase == "open" or not open_snapshot or not open_snapshot.get("precursor"):
        precursor = evaluate_precursor(
            state,
            db,
            cfg,
            now_ts=now,
            event_started_at=anchor,
            dominant_side=analysis["dominant_side"],
            markets=event_summary.get("spread", ()),
        )
    else:
        precursor = open_snapshot.get("precursor") or {}
    analysis["precursor"] = precursor

    if phase == "close":
        flush_open, aligned = _align_close_oi(open_snapshot, analysis)
        analysis.update(aligned)
        if analysis.get("oi_basis") == "aligned":
            _apply_aligned_oi_score(analysis, cfg)
        fq = evaluate_flush_quality(flush_open, analysis)
        analysis["flush_quality"] = fq
        # 收口建议优先采用出清质量研判
        if fq.get("advice"):
            analysis["advice"] = fq["advice"]
        analysis["open_snapshot"] = open_snapshot
    else:
        analysis["open_snapshot"] = _open_analysis_snapshot(analysis)

    return analysis


# --------------------------------------------------------------------------
# 辅助：从内存 KlineStore + SQLite 聚合窗口 K 线流与 OI
# --------------------------------------------------------------------------
_STORED_OI_LEGS = (
    (("binance", "BTCUSDT"), "oi_usdt_btc"),
    (("binance", "BTCUSDC"), "oi_usdc_btc"),
    (("binance", "BTCUSD_PERP"), "oi_coinm_btc"),
)


def _metric_value(row, key: str) -> float | None:
    try:
        value = row[key]
    except (KeyError, IndexError):
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def hydrate_state_from_metrics(state: MarketState, db: Database, start_ts: float, end_ts: float) -> None:
    """Replay saved minute rows into memory without writing the database."""
    for row in db.get_metrics_range(start_ts, end_ts):
        ts = _metric_value(row, "minute_ts")
        if ts is None or ts <= 0:
            continue
        native = {}
        for key, column in _STORED_OI_LEGS:
            amount = _metric_value(row, column)
            if amount is not None and amount > 0:
                native[key] = ContractOI(amount, "BTC", amount, ts)
        if native:
            state.record_oi_snapshot(ts, None, None, None, native=native)
        quotes = {}
        for key in QUOTE_FIELDS:
            amount = _metric_value(row, key)
            if amount is not None:
                quotes[key] = amount
        premium = _metric_value(row, "coinbase_premium_cg_pct")
        if premium is None:
            premium = _metric_value(row, "coinbase_premium_pct")
        if premium is not None:
            quotes["coinbase_premium_pct"] = premium
        if quotes:
            state.record_quotes(ts, quotes)
        for key in LS_FIELDS:
            amount = _metric_value(row, key)
            if amount is not None and amount > 0:
                state.record_field(key, amount, ts, ts)


def _aggregate_window_metrics(
    state: MarketState, db: Database | None, start_ts: float, end_ts: float
) -> dict:
    start_minute = math.ceil(start_ts / 60) * 60
    last_minute = math.floor(end_ts / 60) * 60 - 60
    expected = max(1, int((last_minute - start_minute) // 60) + 1)
    rows = db.get_metrics_range(start_minute, last_minute) if db is not None else []
    by_minute = {r["minute_ts"]: dict(r) for r in rows}
    bars_usdt = state.klines.closed_bars("USDT", start_ts, end_ts, as_of=end_ts)
    bars_spot = state.klines.closed_bars("SPOT", start_ts, end_ts, as_of=end_ts)
    for bar in bars_spot:
        row = by_minute.setdefault(bar.minute_idx * 60, {})
        row.update(spot_close=bar.close, spot_vol_usd=bar.vol_usd, spot_delta_usd=bar.delta_usd)
    perp_by_minute: dict[int, list] = {}
    for venue in ("USDT", "USDC", "COINM"):
        for bar in state.klines.closed_bars(venue, start_ts, end_ts, as_of=end_ts):
            perp_by_minute.setdefault(bar.minute_idx * 60, []).append(bar)
    for minute, bars in perp_by_minute.items():
        row = by_minute.setdefault(minute, {})
        row.update(perp_vol_usd=sum(b.vol_usd for b in bars), perp_delta_usd=sum(b.delta_usd for b in bars))
    for bar in bars_usdt:
        by_minute[bar.minute_idx * 60]["usdt_close"] = bar.close

    price_bars = bars_usdt or bars_spot
    if len(price_bars) / expected >= 0.65:
        p_open, p_close = price_bars[0].open, price_bars[-1].close
        p_high, p_low = max(b.high for b in price_bars), min(b.low for b in price_bars)
    else:
        ordered = [by_minute[m] for m in sorted(by_minute)]
        field = max(("usdt_close", "spot_close", "usdt_mark"),
                    key=lambda key: sum(bool(r.get(key)) for r in ordered))
        prices = [r[field] for r in ordered if r.get(field)]
        p_open, p_close = (prices[0], prices[-1]) if prices else (None, None)
        p_low, p_high = (min(prices), max(prices)) if prices else (None, None)

    oi = state.compare_contract_oi(start_ts, end_ts, hourly_start=True)
    cb_prem_avg = state.cb_premium_avg((end_ts - start_ts) / 3600, end_ts)
    if cb_prem_avg is None and rows:
        cb_vals = [r["coinbase_premium_cg_pct"] for r in rows if r["coinbase_premium_cg_pct"] is not None]
        cb_prem_avg = sum(cb_vals) / len(cb_vals) if cb_vals else None

    res = {
        "price_open": p_open, "price_close": p_close, "price_high": p_high, "price_low": p_low,
        "price_change_pct": (p_close / p_open - 1.0) * 100.0 if p_open and p_close else None,
        "range_pct": (p_high / p_low - 1.0) * 100.0 if p_high and p_low else None,
        "oi_start_btc": oi["start_btc"], "oi_end_btc": oi["end_btc"],
        "oi_change_btc": oi["change_btc"], "oi_change_pct": oi["change_pct"],
        "oi_evidence": oi, "cb_prem_avg": cb_prem_avg,
    }
    for venue in ("spot", "perp"):
        for metric in ("vol_usd", "delta_usd"):
            key = f"{venue}_{metric}"
            res[key] = sum(r.get(key) or 0.0 for r in by_minute.values())
        res[f"{venue}_coverage"] = sum(r.get(f"{venue}_delta_usd") is not None
                                       for r in by_minute.values()) / expected
    return res


# --------------------------------------------------------------------------
# 3. 睡前「挂树风险体检」(/check & 01:00 自动推送)
# --------------------------------------------------------------------------
def build_bedtime_checkup(
    state: MarketState,
    db: Database | None,
    cfg: dict,
    now_ts: float | None = None,
) -> dict:
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})
    crowded_long = float(sc.get("retail_crowded_long", 2.3))
    crowded_short = float(sc.get("retail_crowded_short", 0.65))
    cb_bull = float(sc.get("cb_premium_bull_pct", 0.03))
    cb_bear = float(sc.get("cb_premium_bear_pct", -0.05))

    agg_4h = _aggregate_window_metrics(state, db, now - 4 * 3600, now)
    with state._lock:
        view = state.oi_view(now)
        cur_oi = view["total"]
        oi_pct_7d = state.oi_7d_percentile(now_ts=now)
        oi_bn, oi_bb, oi_ox = view["binance"], view["bybit"], view["okx"]
        oi_usdt, oi_usdc, oi_coinm = (view["legs"].get(("binance", symbol))
                                      for symbol in ("BTCUSDT", "BTCUSDC", "BTCUSD_PERP"))
        quotes = state.quotes_at(now)
        usdt_basis, coinm_basis = quotes.get("usdt_basis_pct"), quotes.get("coinm_basis_pct")
        usdt_funding, coinm_funding = quotes.get("usdt_funding_pct"), quotes.get("coinm_funding_pct")
        bybit_funding, okx_funding = quotes.get("bybit_funding_pct"), quotes.get("okx_funding_pct")
        cb_prem_now = quotes.get("coinbase_premium_pct")
        cb_price = state.coinbase_price
        global_ls, top_ls = quotes.get("global_ls_usdt"), quotes.get("top_ls_usdt")
        top_ls_coinm = quotes.get("top_ls_coinm")
        price_now = state.current_price() or agg_4h.get("price_close")

    cb_prem_4h = agg_4h.get("cb_prem_avg")
    oi_4h_pct = agg_4h["oi_change_pct"]
    range_4h_pct = agg_4h.get("range_pct")
    price_4h_pct = agg_4h.get("price_change_pct")
    spot_delta_4h = agg_4h["spot_delta_usd"]
    perp_delta_4h = agg_4h["perp_delta_usd"]
    spot_vol_4h = agg_4h["spot_vol_usd"]
    perp_vol_4h = agg_4h["perp_vol_usd"]

    risk_factors: list[str] = []

    # 1) 全网 7d OI 火药桶水位 + 4h 增仓横盘 (0~30)
    dim_oi = 0.0
    if oi_pct_7d is not None:
        dim_oi += 20.0 * _clamp01((oi_pct_7d - 55.0) / 40.0)
        if oi_pct_7d >= 80.0:
            risk_factors.append(f"可比合约持仓量处于近 7 天第 {oi_pct_7d:.0f} 百分位")
    if oi_4h_pct is not None and oi_4h_pct > 0.2:
        buildup = 10.0 * _clamp01(oi_4h_pct / 2.2)
        if range_4h_pct is not None and range_4h_pct < 1.8:
            buildup = min(10.0, buildup * 1.25)
            risk_factors.append(f"近 4h 窄幅横盘({range_4h_pct:.2f}%)下可比持仓增加 {oi_4h_pct:+.2f}%")
        elif oi_4h_pct >= 1.2:
            risk_factors.append(f"近 4h 可比合约持仓增加 {oi_4h_pct:+.2f}%")
        dim_oi += buildup
    dim_oi = min(30.0, dim_oi)

    # 2) 4h 现货 vs 合约背离 + Coinbase 机构溢价 (0~25)
    dim_flow = 0.0
    spot_ratio = (spot_delta_4h / spot_vol_4h) if spot_vol_4h > 0 else 0.0
    perp_ratio = (perp_delta_4h / perp_vol_4h) if perp_vol_4h > 0 else 0.0
    if spot_delta_4h < -3_000_000 and perp_delta_4h > 0:
        div_strength = max(_clamp01((-spot_delta_4h) / 25_000_000.0), _clamp01((perp_ratio - spot_ratio) / 0.12))
        dim_flow = 25.0 * max(0.55, div_strength)
        risk_factors.append(
            f"4h 现货{fmt_net_usd(spot_delta_4h)}，合约{fmt_net_usd(perp_delta_4h)}"
        )
    elif spot_delta_4h > 3_000_000 and perp_delta_4h < 0:
        div_strength = max(_clamp01(spot_delta_4h / 25_000_000.0), _clamp01((spot_ratio - perp_ratio) / 0.12))
        dim_flow = 20.0 * max(0.5, div_strength)
        risk_factors.append(
            f"4h 现货{fmt_net_usd(spot_delta_4h)}，合约{fmt_net_usd(perp_delta_4h)}"
        )
    else:
        pressure = max(_clamp01(abs(spot_ratio) / 0.10), _clamp01(abs(spot_delta_4h) / 35_000_000.0))
        dim_flow = 15.0 * pressure
        if abs(spot_delta_4h) >= 15_000_000:
            risk_factors.append(f"4h 现货{fmt_net_usd(spot_delta_4h)}")

    cb_ref = cb_prem_4h if cb_prem_4h is not None else cb_prem_now
    if cb_ref is not None:
        if cb_ref <= cb_bear or (cb_prem_now is not None and cb_prem_now <= cb_bear * 1.3):
            cb_pts = 10.0 * _clamp01((-cb_ref) / max(0.02, abs(cb_bear) * 1.6))
            dim_flow = min(25.0, dim_flow + max(4.0, cb_pts))
            risk_factors.append(
                f"Coinbase 对 Binance 现货溢价偏低（参考值 {cb_ref:+.3f}%）"
            )
        elif cb_ref >= cb_bull * 1.5 and perp_delta_4h < 0:
            dim_flow = min(25.0, dim_flow + 6.0)
            risk_factors.append(f"Coinbase 正溢价 ({cb_ref:+.3f}%) ，合约主动净卖")

    # 3) 散户 vs 大户多空比劈叉 (0~25)
    dim_ls = 0.0
    if global_ls is not None:
        if global_ls >= 1.7:
            dim_ls += 18.0 * _clamp01((global_ls - 1.65) / max(0.4, crowded_long - 1.4))
            if global_ls >= crowded_long:
                risk_factors.append(f"Binance 全体账户多空比偏高（{global_ls:.2f}）")
        elif global_ls <= 0.95:
            dim_ls += 18.0 * _clamp01((0.95 - global_ls) / max(0.2, 0.95 - crowded_short))
            if global_ls <= crowded_short:
                risk_factors.append(f"Binance 全体账户多空比偏低（{global_ls:.2f}）")
        if top_ls is not None:
            if global_ls >= 1.8 and top_ls <= global_ls * 0.72:
                dim_ls += 7.0
                risk_factors.append(f"Binance 大户持仓多空比 {top_ls:.2f}，全体账户多空比 {global_ls:.2f}")
            elif global_ls <= 0.9 and top_ls >= global_ls * 1.35:
                dim_ls += 7.0
                risk_factors.append(f"Binance 大户持仓多空比 {top_ls:.2f}，全体账户多空比 {global_ls:.2f}")
    dim_ls = min(25.0, dim_ls)

    # 4) 三所资金费率与期现基差过热 (0~20)
    dim_heat = 0.0
    fr_vals = [abs(x) for x in (usdt_funding, coinm_funding, bybit_funding, okx_funding) if x is not None]
    max_fr = max(fr_vals) if fr_vals else 0.0
    if max_fr > 0.012:
        dim_heat += 12.0 * _clamp01((max_fr - 0.012) / 0.035)
        if max_fr >= 0.025:
            risk_factors.append(
                "资金费率绝对值偏高：" + "、".join(f"{name} {rate:+.4f}%" for name, rate in (
                    ("Binance U本位", usdt_funding), ("Binance 币本位", coinm_funding),
                    ("Bybit", bybit_funding), ("OKX", okx_funding)) if rate is not None and abs(rate) >= 0.025)
            )
    max_basis = max(abs(usdt_basis or 0.0), abs(coinm_basis or 0.0))
    if max_basis > 0.04:
        dim_heat += 8.0 * _clamp01((max_basis - 0.04) / 0.08)
        if max_basis >= 0.07:
            risk_factors.append("标记价与指数价偏离：" + "、".join(f"{name} {basis:+.3f}%" for name, basis in (
                ("U本位", usdt_basis), ("币本位", coinm_basis)) if basis is not None and abs(basis) >= 0.07))
    dim_heat = min(20.0, dim_heat)

    fragility = round(min(100.0, max(0.0, dim_oi + dim_flow + dim_ls + dim_heat)), 1)

    if fragility >= 65.0:
        risk_level = "high"
        badge = "🔴 高危"
    elif fragility >= 38.0:
        risk_level = "medium"
        badge = "🟡 中等风险"
    else:
        risk_level = "low"
        badge = "🟢 较低风险"

    advice = "如已有隔夜净敞口，可结合上述风险复核原有仓位安排。"
    missing = []
    if min(agg_4h["spot_coverage"], agg_4h["perp_coverage"]) < 0.8:
        missing.append("4h 行情覆盖不足")
    if oi_4h_pct is None:
        missing.append("合约持仓缺少可比样本")
    if global_ls is None or not fr_vals or (usdt_basis is None and coinm_basis is None):
        missing.append("多空比、费率或基差缺少有效样本")
    if missing:
        risk_factors = missing
        risk_level, badge = "insufficient", "⚪ 数据不足 · 风险待定"
        advice = "样本不足，暂缓风险定级。"
    if not risk_factors:
        risk_factors.append("各维度指标暂时均衡，未见明显极端拥挤或背离")

    return {
        "ts": now,
        "price_now": price_now,
        "fragility_score": fragility,
        "risk_level": risk_level,
        "badge": badge,
        "advice": advice,
        "risk_factors": risk_factors,
        "oi_total_btc": cur_oi,
        "oi_global_btc": cur_oi,
        "oi_binance_btc": oi_bn,
        "oi_bybit_btc": oi_bb,
        "oi_okx_btc": oi_ox,
        "oi_usdt_btc": oi_usdt,
        "oi_usdc_btc": oi_usdc,
        "oi_coinm_btc": oi_coinm,
        "oi_pct_7d": oi_pct_7d,
        "oi_4h_pct": oi_4h_pct,
        "spot_coverage": agg_4h["spot_coverage"], "perp_coverage": agg_4h["perp_coverage"],
        "oi_evidence": agg_4h["oi_evidence"],
        "price_4h_pct": price_4h_pct,
        "range_4h_pct": range_4h_pct,
        "spot_delta_4h": spot_delta_4h,
        "perp_delta_4h": perp_delta_4h,
        "usdt_basis_pct": usdt_basis,
        "coinm_basis_pct": coinm_basis,
        "usdt_funding_pct": usdt_funding,
        "coinm_funding_pct": coinm_funding,
        "bybit_funding_pct": bybit_funding,
        "okx_funding_pct": okx_funding,
        "coinbase_price": cb_price,
        "cb_prem_now": cb_prem_now,
        "cb_prem_4h": cb_prem_4h,
        "global_ls_usdt": global_ls,
        "top_ls_usdt": top_ls,
        "top_ls_coinm": top_ls_coinm,
        "dims": {
            "oi": round(dim_oi, 1),
            "flow": round(dim_flow, 1),
            "ls": round(dim_ls, 1),
            "heat": round(dim_heat, 1),
        },
    }


# --------------------------------------------------------------------------
# 4. 晨间「夜间复盘与拆对冲指南」(/night & 07:00 自动推送)
# --------------------------------------------------------------------------
def build_morning_report(
    state: MarketState,
    db: Database | None,
    cfg: dict,
    hours: float | None = None,
    now_ts: float | None = None,
) -> dict:
    now = time.time() if now_ts is None else now_ts
    sched = cfg.get("schedule", {})
    det_cfg = cfg.get("detection", {})
    lookback_h = float(hours if (hours is not None and hours > 0) else sched.get("overnight_lookback_hours", 6.0))
    start_ts = now - lookback_h * 3600.0
    bin_usd = float(det_cfg.get("cluster_bin_usd", 50.0))

    agg = _aggregate_window_metrics(state, db, start_ts, now)
    liq_rows = _historical_liquidations(db, cfg, start_ts, now) if db is not None else []
    ev_rows = db.get_events_range(start_ts, now) if db is not None else []
    feed_coverage = {}
    if db is not None:
        if not getattr(db, "readonly", False):
            state.feed_health.checkpoint(db, now)
        coverage = db.feed_coverage(start_ts, now)
        feed_coverage = {
            venue: min(coverage.get(feed, 0.0) for feed in feeds)
            for venue, feeds in liquidation_feeds(cfg).items()
        }
    retest_counts: dict[str, int] = {}
    highlight = max(ev_rows, key=lambda row: row["total_usd"] or 0, default=None)
    for row in ev_rows:
        if not row["analysis_json"]:
            continue
        try:
            retest = json.loads(row["analysis_json"]).get("retest")
        except (AttributeError, ValueError):
            continue
        if retest and (retest.get("result_ts") or 0) <= now:
            status = retest["status"]
            retest_counts[status] = retest_counts.get(status, 0) + 1

    long_liqs = [r for r in liq_rows if r["side"] == "LONG"]
    short_liqs = [r for r in liq_rows if r["side"] == "SHORT"]
    long_usd = sum(float(r["notional_usd"]) for r in long_liqs)
    short_usd = sum(float(r["notional_usd"]) for r in short_liqs)
    total_liq_usd = long_usd + short_usd
    usdt_liq_usd = sum(float(r["notional_usd"]) for r in liq_rows if r["market"] == "USDT")
    usdc_liq_usd = sum(float(r["notional_usd"]) for r in liq_rows if r["market"] == "USDC")
    coinm_liq_usd = sum(float(r["notional_usd"]) for r in liq_rows if r["market"] == "COINM")
    binance_liq_usd = sum(
        float(r["notional_usd"]) for r in liq_rows
        if (r["exchange"] if "exchange" in r.keys() else "binance") == "binance"
    )
    bybit_liq_usd = sum(
        float(r["notional_usd"]) for r in liq_rows
        if (r["exchange"] if "exchange" in r.keys() else "binance") == "bybit"
    )
    okx_liq_usd = sum(
        float(r["notional_usd"]) for r in liq_rows
        if (r["exchange"] if "exchange" in r.keys() else "binance") == "okx"
    )

    long_cluster = compute_price_cluster(long_liqs, bin_usd=bin_usd)
    short_cluster = compute_price_cluster(short_liqs, bin_usd=bin_usd)

    price_chg = agg.get("price_change_pct") or 0.0
    amp = agg.get("range_pct") or 0.0
    oi_chg_pct = agg.get("oi_change_pct")
    oi_chg_btc = agg.get("oi_change_btc")
    spot_delta = agg.get("spot_delta_usd") or 0.0
    perp_delta = agg.get("perp_delta_usd") or 0.0
    cb_prem_avg = agg.get("cb_prem_avg")

    with state._lock:
        reference_price = state.current_price()
        quotes = state.quotes_at(now)
        basis_now, funding_now = quotes.get("usdt_basis_pct"), quotes.get("usdt_funding_pct")
        cb_prem_now = quotes.get("coinbase_premium_pct")
        global_ls, top_ls = quotes.get("global_ls_usdt"), quotes.get("top_ls_usdt")

    min_night_liq = max(1_000_000.0, float(det_cfg.get("min_total_usd", 1_500_000)))
    cb_ref = cb_prem_avg if cb_prem_avg is not None else cb_prem_now
    same_dir_spot = (
        (price_chg >= 0.4 and spot_delta > 0)
        or (price_chg <= -0.4 and spot_delta < 0)
        or (cb_ref is not None and ((price_chg >= 0.8 and cb_ref >= 0.03) or (price_chg <= -0.8 and cb_ref <= -0.03)))
    )

    if min(agg["spot_coverage"], agg["perp_coverage"]) < 0.8 or agg["price_change_pct"] is None:
        regime, regime_badge = "insufficient", "⚪ 行情样本不足"
        hedge_hint = "窗口分钟行情不足，走势待定。"
    elif (
        (total_liq_usd >= min_night_liq and oi_chg_pct is not None and oi_chg_pct <= -0.35)
        or (total_liq_usd >= 2.0 * min_night_liq and (oi_chg_pct is None or oi_chg_pct <= 0.05) and not same_dir_spot)
    ):
        regime = "perp_flush"
        if oi_chg_pct is None:
            regime_badge = "强平活跃，持仓变化待定"
        elif oi_chg_pct < 0:
            regime_badge = "强平活跃，持仓回落"
        else:
            regime_badge = "强平活跃，持仓未回落"
        hedge_hint = "强平金额达到观察门槛。"
    elif (abs(price_chg) >= 0.8 and same_dir_spot and (oi_chg_pct is None or oi_chg_pct >= -0.2)) or (
        abs(price_chg) >= 1.5 and same_dir_spot
    ):
        regime = "spot_trend"
        dir_txt = "上涨" if price_chg > 0 else "下跌"
        regime_badge = f"价格{dir_txt}，现货指标同向"
        hedge_hint = "现货主动净额或现货溢价与价格方向一致。"
    elif (amp < 1.5 and total_liq_usd < min_night_liq and oi_chg_pct is not None
          and ((feed_coverage and min(feed_coverage.values()) < 0.8)
               or not cfg.get("storage", {}).get("store_all_liquidations", True))):
        regime, regime_badge = "insufficient", "⚪ 强平流覆盖不足"
        hedge_hint = "价格区间偏窄，强平样本覆盖不足，强平活跃度待定。"
    elif amp < 1.5 and total_liq_usd < min_night_liq and oi_chg_pct is not None:
        regime = "quiet_chop"
        regime_badge = "窄幅波动，已记录强平较少"
        hedge_hint = f"窗口振幅 {amp:.2f}%。"
    elif oi_chg_pct is None:
        regime, regime_badge = "insufficient", "⚪ 合约持仓变化不可比"
        hedge_hint = "杠杆变化待定，以下价格和强平数据供复盘。"
    else:
        regime = "mixed_volatility"
        regime_badge = "方向证据混合"
        hedge_hint = "当前窗口缺少一致的方向信号。"

    return {
        "start_ts": start_ts,
        "end_ts": now,
        "hours": lookback_h,
        "price_open": agg.get("price_open"),
        "price_close": agg.get("price_close"),
        "reference_price": reference_price,
        "price_high": agg.get("price_high"),
        "price_low": agg.get("price_low"),
        "price_change_pct": agg.get("price_change_pct"),
        "range_pct": agg.get("range_pct"),
        "oi_start_btc": agg.get("oi_start_btc"),
        "oi_end_btc": agg.get("oi_end_btc"),
        "oi_change_btc": oi_chg_btc,
        "oi_change_pct": oi_chg_pct,
        "spot_coverage": agg["spot_coverage"], "perp_coverage": agg["perp_coverage"],
        "oi_evidence": agg["oi_evidence"],
        "spot_vol_usd": agg.get("spot_vol_usd", 0.0),
        "spot_delta_usd": spot_delta,
        "perp_vol_usd": agg.get("perp_vol_usd", 0.0),
        "perp_delta_usd": perp_delta,
        "basis_now": basis_now,
        "funding_now": funding_now,
        "cb_prem_now": cb_prem_now,
        "cb_prem_avg": cb_prem_avg,
        "global_ls_usdt": global_ls,
        "top_ls_usdt": top_ls,
        "total_liq_usd": total_liq_usd,
        "long_liq_usd": long_usd,
        "short_liq_usd": short_usd,
        "usdt_liq_usd": usdt_liq_usd,
        "usdc_liq_usd": usdc_liq_usd,
        "coinm_liq_usd": coinm_liq_usd,
        "binance_liq_usd": binance_liq_usd,
        "bybit_liq_usd": bybit_liq_usd,
        "okx_liq_usd": okx_liq_usd,
        "n_liquidations": len(liq_rows),
        "n_events": len(ev_rows),
        "feed_coverage": feed_coverage,
        "retest_counts": retest_counts,
        "highlight_event": dict(highlight) if highlight is not None else None,
        "long_cluster": long_cluster,
        "short_cluster": short_cluster,
        "regime": regime,
        "regime_badge": regime_badge,
        "hedge_hint": hedge_hint,
    }


# --------------------------------------------------------------------------
# 5. BTC 滑动窗口脉冲检测器
# --------------------------------------------------------------------------
class BtcRollingWindow:
    def __init__(self, seconds: float) -> None:
        self.seconds = float(seconds)
        self.items: list[tuple[float, int, Liq]] = []
        self._sequence = 0
        self.total = 0.0
        self.long = 0.0
        self.short = 0.0
        self.usdt = 0.0
        self.usdc = 0.0
        self.coinm = 0.0
        self.binance = 0.0
        self.bybit = 0.0
        self.okx = 0.0
        self.second_counts: dict[int, int] = {}

    def add(self, liq: Liq) -> None:
        self._sequence += 1
        heapq.heappush(self.items, (liq.window_ts, self._sequence, liq))
        self.total += liq.notional_usd
        if liq.side == "LONG":
            self.long += liq.notional_usd
        else:
            self.short += liq.notional_usd

        if liq.market == "USDT":
            self.usdt += liq.notional_usd
        elif liq.market == "USDC":
            self.usdc += liq.notional_usd
        else:
            self.coinm += liq.notional_usd

        if liq.exchange == "bybit":
            self.bybit += liq.notional_usd
        elif liq.exchange == "okx":
            self.okx += liq.notional_usd
        else:
            self.binance += liq.notional_usd

        sec = int(liq.window_ts)
        self.second_counts[sec] = self.second_counts.get(sec, 0) + 1

    def expire(self, now: float) -> None:
        cutoff = now - self.seconds
        while self.items and self.items[0][0] < cutoff:
            ts, _, l = heapq.heappop(self.items)
            self.total -= l.notional_usd
            if l.side == "LONG":
                self.long -= l.notional_usd
            else:
                self.short -= l.notional_usd
            if l.market == "USDT":
                self.usdt -= l.notional_usd
            elif l.market == "USDC":
                self.usdc -= l.notional_usd
            else:
                self.coinm -= l.notional_usd

            if l.exchange == "bybit":
                self.bybit -= l.notional_usd
            elif l.exchange == "okx":
                self.okx -= l.notional_usd
            else:
                self.binance -= l.notional_usd

            sec = int(ts)
            rem = self.second_counts.get(sec, 0) - 1
            if rem <= 0:
                self.second_counts.pop(sec, None)
            else:
                self.second_counts[sec] = rem

        if not self.items:
            self.total = self.long = self.short = 0.0
            self.usdt = self.usdc = self.coinm = 0.0
            self.binance = self.bybit = self.okx = 0.0
            self.second_counts.clear()

    @property
    def active_seconds(self) -> int:
        return len(self.second_counts)

    @property
    def n_exchanges(self) -> int:
        return sum(1 for v in (self.binance, self.bybit, self.okx) if v > 1e-6)


class Baseline:
    def __init__(self, minutes: int) -> None:
        self.minutes = int(minutes)
        self.buckets: deque[list] = deque()
        self.sum = 0.0
        self.start_idx = int(time.time() // 60)

    def add(self, now: float, usd: float) -> None:
        idx = int(now // 60)
        if self.buckets and self.buckets[-1][0] == idx:
            self.buckets[-1][1] += usd
        else:
            self.buckets.append([idx, usd])
        self.sum += usd
        self._prune(idx)

    def _prune(self, cur: int) -> None:
        while self.buckets and self.buckets[0][0] < cur - self.minutes:
            self.sum -= self.buckets.popleft()[1]
        if not self.buckets:
            self.sum = 0.0

    def avg_per_minute(self, now: float, window_s: float, min_minutes: int,
                       complete: set[int] | None = None) -> float | None:
        cur = int(now // 60)
        self._prune(cur)
        cutoff = cur - math.ceil(window_s / 60)
        if complete is not None:
            if len(complete) < max(1, min_minutes):
                return None
            return sum(usd for idx, usd in self.buckets if idx in complete) / len(complete)
        recent = 0.0
        for idx, usd in reversed(self.buckets):
            if idx < cutoff:
                break
            recent += usd
        span = cutoff - max(self.start_idx, cur - self.minutes)
        if span <= 0 or span < min_minutes:
            return None
        return max(self.sum - recent, 0.0) / span

    def resize(self, minutes: int, now: float | None = None) -> None:
        cur = int((time.time() if now is None else now) // 60)
        old = self.minutes
        if minutes > old:
            self.start_idx = max(self.start_idx, cur - old)
        self.minutes = int(minutes)
        self._prune(cur)


class Event:
    def __init__(
        self,
        eid: str,
        trigger_total: float,
        trigger_reason: str,
        is_night_mode: bool,
        now: float,
        max_timeline: int,
    ) -> None:
        self.id = eid
        self.status = "open"
        self.trigger_reason = trigger_reason
        self.is_night_mode = is_night_mode
        self.started_at: float | None = None
        self.last_ts: float | None = None
        self.triggered_at = now
        self.closed_at: float | None = None
        self.oi_anchor_at: float | None = None
        self.trigger_total = trigger_total
        self.peak = trigger_total
        self.last_hot = now
        self.total = self.long = self.short = 0.0
        self.usdt = self.usdc = self.coinm = 0.0
        self.binance = self.bybit = self.okx = 0.0
        self.liqs: list[Liq] = []
        self.n = 0
        self.active_secs: set[int] = set()
        self.pending: list[tuple] = []
        self.tl_count = 0
        self.max_tl = max_timeline
        self.cluster: dict = {}
        self.analysis: dict = {}
        self.open_snapshot: dict | None = None
        self._markets: dict[tuple[str, str], dict] = {}

    def add(self, l: Liq) -> None:
        self.started_at = l.ts if self.started_at is None else min(self.started_at, l.ts)
        self.last_ts = l.ts if self.last_ts is None else max(self.last_ts, l.ts)
        market = self._markets.setdefault((l.exchange, l.symbol), {
            "exchange": l.exchange, "symbol": l.symbol, "first_ts": l.ts,
            "first_arrival": l.arrival, "usd": 0.0, "count": 0,
        })
        market["first_ts"] = min(market["first_ts"], l.ts)
        market["first_arrival"] = min(market["first_arrival"], l.arrival)
        market["usd"] += l.notional_usd
        market["count"] += 1
        self.n += 1
        self.total += l.notional_usd
        if l.side == "LONG":
            self.long += l.notional_usd
        else:
            self.short += l.notional_usd
        if l.market == "USDT":
            self.usdt += l.notional_usd
        elif l.market == "USDC":
            self.usdc += l.notional_usd
        else:
            self.coinm += l.notional_usd

        if l.exchange == "bybit":
            self.bybit += l.notional_usd
        elif l.exchange == "okx":
            self.okx += l.notional_usd
        else:
            self.binance += l.notional_usd

        self.active_secs.add(int(l.window_ts))
        self.liqs.append(l)
        if self.tl_count < self.max_tl:
            self.pending.append(
                (self.id, *l.row())
            )
            self.tl_count += 1

    @property
    def n_exchanges(self) -> int:
        return sum(1 for v in (self.binance, self.bybit, self.okx) if v > 1e-6)

    def summary_dict(self) -> dict:
        spread = [
            {**m, "lead_seconds": m["first_ts"] - self.started_at, "share": m["usd"] / self.total}
            for m in sorted(self._markets.values(), key=lambda m: (m["first_ts"], -m["usd"]))
        ]
        return {
            "id": self.id,
            "started_at": self.started_at,
            "ended_at": self.last_ts,
            "oi_anchor_at": self.oi_anchor_at,
            "spread": spread,
            "total_usd": self.total,
            "long_usd": self.long,
            "short_usd": self.short,
            "usdt_usd": self.usdt,
            "usdc_usd": self.usdc,
            "coinm_usd": self.coinm,
            "binance_usd": self.binance,
            "bybit_usd": self.bybit,
            "okx_usd": self.okx,
            "n_exchanges": self.n_exchanges,
            "n_liquidations": self.n,
            "active_seconds": len(self.active_secs),
            "dominant_side": "LONG" if self.long >= self.short else "SHORT",
        }

    def to_row(self) -> dict:
        c = self.cluster
        a = self.analysis
        return {
            "id": self.id,
            "started_at": self.started_at,
            "ended_at": self.last_ts,
            "status": self.status,
            "trigger_reason": self.trigger_reason,
            "is_night_mode": 1 if self.is_night_mode else 0,
            "trigger_total_usd": self.trigger_total,
            "peak_window_usd": self.peak,
            "total_usd": self.total,
            "long_usd": self.long,
            "short_usd": self.short,
            "usdt_usd": self.usdt,
            "usdc_usd": self.usdc,
            "coinm_usd": self.coinm,
            "binance_usd": self.binance,
            "bybit_usd": self.bybit,
            "okx_usd": self.okx,
            "n_exchanges": self.n_exchanges,
            "n_liquidations": self.n,
            "active_seconds": len(self.active_secs),
            "price_low": c.get("price_low"),
            "price_high": c.get("price_high"),
            "vwap_price": c.get("vwap_price"),
            "cluster_low": c.get("cluster_low"),
            "cluster_high": c.get("cluster_high"),
            "cluster_usd": c.get("cluster_usd"),
            "cluster_share_pct": c.get("cluster_share_pct"),
            "exhaustion_score": a.get("score"),
            "verdict": a.get("verdict"),
            "dominant_side": a.get("dominant_side") or ("LONG" if self.long >= self.short else "SHORT"),
            "analysis_json": json.dumps(a, ensure_ascii=False) if a else None,
        }


class BtcPulseDetector:
    def __init__(
        self,
        cfg: dict,
        db: Database,
        state: MarketState,
        notifier=None,
        collector: MarketCollector | None = None,
        base_cfg: dict | None = None,
    ) -> None:
        self.cfg = cfg
        self.db = db
        self.state = state
        self.notifier = notifier
        self.collector = collector

        defaults = base_cfg or cfg
        self.base_params: dict[str, int | float | str | bool] = {}
        for spec in PARAM_SPEC_MAP.values():
            raw = defaults[spec.section][spec.key]
            self.base_params[spec.key] = parse_param_value(spec, raw)

        d = cfg["detection"]
        sch = cfg["schedule"]
        self.window_s = float(d["window_seconds"])
        self.min_total = float(d["min_total_usd"])
        self.min_active_s = int(d["min_active_seconds"])
        self.base_min = int(d["baseline_minutes"])
        self.min_base_min = int(d["min_baseline_minutes"])
        self.mult = float(d["baseline_multiplier"])
        self.end_ratio = float(d["end_ratio"])
        self.quiet = float(d["quiet_seconds"])
        self.cluster_bin_usd = float(d.get("cluster_bin_usd", 50.0))
        self.max_tl = int(d.get("max_timeline_rows", 5000))

        self.tz_offset = float(sch.get("tz_offset_hours", 8.0))
        self.bedtime_time = str(sch.get("bedtime_report_time", "01:00"))
        self.morning_time = str(sch.get("morning_report_time", "07:00"))
        self.lookback_hours = float(sch.get("overnight_lookback_hours", 6.0))

        self.store_all = bool(cfg["storage"].get("store_all_liquidations", True))
        self.tg_open = bool(cfg["telegram"].get("notify_on_open", True))
        self.tg_close = bool(cfg["telegram"].get("notify_on_close", True))

        self.overrides: set[str] = set()
        self.window = BtcRollingWindow(self.window_s)
        self.baseline = Baseline(self.base_min)
        self._venue_baselines = {venue.lower(): Baseline(self.base_min) for venue in liquidation_feeds(cfg)}
        self.event: Event | None = None
        self._closing: tuple[str, float] | None = None
        self._close_failures = 0
        self._flush_failures = 0
        self.last_flush_seconds = 0.0
        self.last_tick: float | None = None
        self.pending_liqs: list[tuple] = []
        self.msg_count = 0
        self.rejected_liqs: Counter[tuple[str, str]] = Counter()
        self.started = time.time()
        self.last_msg = 0.0
        self._last_save = 0.0
        self._last_eid = ""
        self._eid_seq = 0
        self._retests = {
            row["id"]: (bool(row["is_night_mode"]), json.loads(row["analysis_json"]))
            for row in db.pending_retests()
        }
        self._retest_check_bucket = -1
        self._last_feed_checkpoint = 0.0
        self._trade_enabled = bool(cfg.get("source", {}).get("trade_flow_enabled", True))
        self._trade_after = {
            row["event_id"]: row["anchor_ts"] for row in db.trade_flows()
        }

    def effective_min_usd(self, now: float | None = None) -> float:
        return self.min_total

    def end_usd_for(self) -> float:
        return self.min_total * self.end_ratio

    def get_params(self) -> dict[str, int | float | str | bool]:
        return {
            "min_total_usd": self.min_total,
            "min_active_seconds": self.min_active_s,
            "window_seconds": self.window_s,
            "baseline_multiplier": self.mult,
            "baseline_minutes": self.base_min,
            "min_baseline_minutes": self.min_base_min,
            "end_ratio": self.end_ratio,
            "quiet_seconds": self.quiet,
            "retest_minutes": self.cfg["scoring"]["retest_minutes"],
            "bedtime_report_time": self.bedtime_time,
            "morning_report_time": self.morning_time,
            "overnight_lookback_hours": self.lookback_hours,
        }

    def _set_param_attr(self, key: str, val, now: float | None = None) -> None:
        spec = PARAM_SPEC_MAP[key]
        if key == "window_seconds":
            self.window_s = float(val)
            self.window.seconds = float(val)
        elif key == "min_total_usd":
            self.min_total = float(val)
        elif key == "min_active_seconds":
            self.min_active_s = int(val)
        elif key == "baseline_multiplier":
            self.mult = float(val)
        elif key == "baseline_minutes":
            self.base_min = int(val)
            self.baseline.resize(int(val), now=now)
            for baseline in self._venue_baselines.values():
                baseline.resize(int(val), now=now)
        elif key == "min_baseline_minutes":
            self.min_base_min = int(val)
        elif key == "end_ratio":
            self.end_ratio = float(val)
        elif key == "quiet_seconds":
            self.quiet = float(val)
        elif key == "bedtime_report_time":
            self.bedtime_time = str(val)
        elif key == "morning_report_time":
            self.morning_time = str(val)
        elif key == "overnight_lookback_hours":
            self.lookback_hours = float(val)
        self.cfg[spec.section][key] = val

    def apply_params(
        self, updates: dict, persist: bool = True, now: float | None = None
    ) -> dict[str, tuple]:
        validated: dict = {}
        for k, v in updates.items():
            spec = PARAM_SPEC_MAP.get(k)
            if spec is None:
                raise ValueError(f"未知参数: {k}")
            validated[k] = parse_param_value(spec, v)
        if not validated:
            return {}
        current = self.get_params()
        changes = {k: (current[k], val) for k, val in validated.items()}
        for k, val in validated.items():
            self._set_param_attr(k, val, now=now)
        if persist:
            self.db.set_settings({f"param.{k}": json.dumps(val) for k, val in validated.items()})
            self.overrides.update(validated.keys())
            # 若动态调整了 01:00 / 07:00 推送时间，清掉今日已发标记以便新时间当天生效
            if "bedtime_report_time" in validated:
                self.db.reset_report_slot("bedtime")
            if "morning_report_time" in validated:
                self.db.reset_report_slot("morning")
        return changes

    def reset_params(
        self, keys: list[str] | None = None, persist: bool = True, now: float | None = None
    ) -> dict[str, tuple]:
        target_keys = list(PARAM_SPEC_MAP) if keys is None else list(dict.fromkeys(keys))
        for k in target_keys:
            if k not in PARAM_SPEC_MAP:
                raise ValueError(f"未知参数: {k}")
        current = self.get_params()
        changes: dict[str, tuple] = {}
        for k in target_keys:
            default_val = self.base_params[k]
            changes[k] = (current[k], default_val)
            self._set_param_attr(k, default_val, now=now)
        if persist:
            if keys is None:
                self.db.delete_settings(prefix="param.")
                self.overrides.clear()
            else:
                self.db.delete_settings(keys=[f"param.{k}" for k in target_keys])
                self.overrides.difference_update(target_keys)
        return changes

    def drop_retired_params(self) -> list[str]:
        """Delete saved night-mute and night-threshold settings."""
        existing = self.db.get_settings(prefix="param.")
        keys = [key for key in existing if key[len("param."):].lower() in RETIRED_PARAM_ALIASES]
        if keys:
            self.db.delete_settings(keys=keys)
            log.info("removed retired settings: %s", ", ".join(keys))
        return keys

    def load_persisted_params(self) -> list[str]:
        self.drop_retired_params()
        raw_map = self.db.get_settings(prefix="param.")
        valid: dict = {}
        for full_key, raw_json in raw_map.items():
            key = full_key[len("param."):]
            spec = PARAM_SPEC_MAP.get(key)
            if spec is None:
                log.warning("ignoring unknown persisted setting: %s", full_key)
                continue
            try:
                parsed_json = json.loads(raw_json)
                valid[key] = parse_param_value(spec, parsed_json)
            except Exception as e:
                log.warning("ignoring invalid persisted setting %s=%r: %s", full_key, raw_json, e)
        if valid:
            self.apply_params(valid, persist=False)
            self.overrides.update(valid.keys())
        return sorted(valid)

    def on_liq(self, liq: Liq) -> None:
        self.msg_count += 1
        self.last_msg = liq.arrival
        if self.store_all:
            self.pending_liqs.append(liq.row())
        issue = liquidation_time_issue(liq.ts, liq.arrival, self.window_s)
        if issue:
            key = (liq.exchange, issue)
            self.rejected_liqs[key] += 1
            if self.rejected_liqs[key] == 1:
                log.warning("ignoring liquidation for live detection: %s %s %s (event_ts=%.3f arrival=%.3f)",
                            liq.exchange, liq.symbol, issue, liq.ts, liq.arrival)
            return
        self.window.add(liq)
        self.baseline.add(liq.arrival, liq.notional_usd)
        if liq.exchange in self._venue_baselines:
            self._venue_baselines[liq.exchange].add(liq.arrival, liq.notional_usd)
        if self.event and self._closing is None:
            self.event.add(liq)

    def tick(self, now: float) -> None:
        self.window.expire(now)
        w = self.window
        ev = self.event
        if self._closing is not None:
            self._close(*self._closing)
        elif ev is None:
            reason = self._should_trigger(now)
            if reason is not None:
                self._open(now, reason)
        else:
            ev.peak = max(ev.peak, w.total)
            if w.total >= self.end_usd_for():
                ev.last_hot = now
            elif now - ev.last_hot >= self.quiet:
                self._close("closed", now=now)
        self.flush(now)
        if now - self._last_feed_checkpoint >= 10:
            self._checkpoint_feeds(now)
        for event_id, anchor in list(self._trade_after.items()):
            if now >= anchor + 65:
                if self._save_flow(event_id, "after", anchor):
                    del self._trade_after[event_id]
        if self._retests and int(now // 5) != self._retest_check_bucket:
            self._retest_check_bucket = int(now // 5)
            self._check_retests(now)
        self.last_tick = now

    def baseline_evidence(self, now: float, venue: str | None = None):
        tracked = liquidation_feeds(self.cfg)
        feeds = tracked[venue] if venue else [feed for group in tracked.values() for feed in group]
        baseline = self._venue_baselines[venue.lower()] if venue else self.baseline
        current = int(now // 60)
        first = max(baseline.start_idx, current - baseline.minutes)
        stop = current - math.ceil(self.window_s / 60)
        health = self.state.feed_health
        complete = health.complete_minutes(feeds, first, stop, now)
        span = max(0, stop - first)
        adequate = health.window_healthy(feeds, now - self.window_s, now)
        if span and len(complete) < span * 0.8:
            adequate = False
        avg = baseline.avg_per_minute(now, self.window_s, self.min_base_min, complete)
        return adequate, avg

    def _should_trigger(self, now: float) -> str | None:
        w = self.window
        eff_min = self.effective_min_usd(now)
        if w.total < 0.5 * eff_min:
            return None
        adequate, base = self.baseline_evidence(now)
        if not adequate:
            return "notional" if w.total >= eff_min else None
        base_win = (base * (self.window_s / 60.0)) if base is not None else 0.0

        if w.total >= eff_min:
            if self.mult <= 0 or base is None or w.total >= self.mult * base_win:
                return "notional"

        if self.min_active_s > 0 and w.active_seconds >= self.min_active_s:
            if w.total >= 0.5 * eff_min:
                if self.mult <= 0 or base is None or w.total >= 0.5 * self.mult * base_win:
                    return "density"

        return None

    def _next_event_id(self, now: float) -> str:
        base_id = time.strftime("%Y%m%d-%H%M%S", time.gmtime(now))
        if base_id == self._last_eid:
            self._eid_seq += 1
            return f"{base_id}-{self._eid_seq}"
        self._last_eid = base_id
        self._eid_seq = 1
        return base_id

    def _notify(self, event_id: str, kind: str, enabled: bool, build) -> None:
        if self.notifier is None or not enabled:
            return
        try:
            text = build()
        except Exception:
            log.exception("failed to build telegram message")
            self.db.record_event_notice(event_id, kind, "failed")
            return
        try:
            self.db.begin_event_notice(event_id, kind)
            receipt = self.notifier.send(text)
        except Exception:
            log.exception("failed to send telegram message")
            self.db.record_event_notice(event_id, kind, "failed")
            return
        hook = getattr(receipt, "add_done_callback", None)
        if hook is None:
            self.db.finish_event_notice(event_id, kind, "unknown")
            return
        hook(lambda done, eid=event_id, notice_kind=kind: self._finish_event_notice(eid, notice_kind, done))

    def _finish_event_notice(self, event_id: str, kind: str, receipt) -> None:
        try:
            outcome = receipt.result()
        except Exception:
            outcome = "unknown"
        if outcome not in ("sent", "failed", "unknown", "disabled"):
            outcome = "unknown"
        try:
            self.db.finish_event_notice(event_id, kind, outcome)
        except Exception:
            log.exception("failed to record event notice for %s", event_id)

    def _open(self, now: float, reason: str) -> None:
        from telegram_bot import msg_event_open

        w = self.window
        eid = self._next_event_id(now)
        ev = Event(
            eid,
            w.total,
            reason,
            False,
            now,
            self.max_tl,
        )
        for _, _, liq in sorted(w.items, key=lambda item: item[1]):
            ev.add(liq)
        ev.oi_anchor_at = w.items[0][0]
        ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
        self.event = ev

        log.warning(
            "🚨 BTC PULSE OPEN id=%s reason=%s window=%s long=%.0f%% secs=%d (BN=%s BB=%s OKX=%s)",
            eid,
            reason,
            fmt_usd(w.total),
            (100.0 * w.long / w.total) if w.total else 0.0,
            w.active_seconds,
            fmt_usd(w.binance),
            fmt_usd(w.bybit),
            fmt_usd(w.okx),
        )

        self._apply_pulse_analysis(ev, phase="open", now_ts=now)
        self._checkpoint_feeds(now)
        cutoff = (int(now // 60) - math.ceil(self.window_s / 60)) * 60
        coverage = self.db.feed_coverage(cutoff - self.base_min * 60, cutoff)
        tracked = liquidation_feeds(self.cfg)
        intensity = {}
        for venue, feed_ids in tracked.items():
            key = venue.lower()
            healthy, avg = self.baseline_evidence(now, venue)
            usd = getattr(w, key)
            covered = min(coverage.get(feed, 0.0) for feed in feed_ids)
            intensity[venue] = {"window_usd": usd, "coverage": covered,
                                "ratio": usd / (avg * self.window_s / 60) if healthy and avg and covered >= 0.8 else None}
        ev.analysis["venue_intensity"] = intensity
        ev.open_snapshot["venue_intensity"] = intensity
        self.db.upsert_event(ev.to_row())
        if self._trade_enabled:
            self._save_flow(ev.id, "trigger", math.floor(now) - 1)
        self._notify(ev.id, "open", self.tg_open,
                     lambda: msg_event_open(ev, self.window_s, tz_offset_hours=self.tz_offset))

    def _apply_pulse_analysis(self, ev: Event, *, phase: str, now_ts: float) -> None:
        """开/收口统一enrich：衰竭分 + 磁力带 + 前兆 +（收口）出清质量。"""
        c = ev.cluster or {}
        analysis = enrich_pulse_analysis(
            ev.summary_dict(),
            self.state,
            self.cfg,
            db=self.db,
            now_ts=now_ts,
            phase=phase,
            open_snapshot=ev.open_snapshot,
            event_price_low=c.get("price_low"),
            event_price_high=c.get("price_high"),
        )
        ev.analysis = analysis
        analysis["event_times"] = {
            "first_liquidation_ts": ev.started_at, "trigger_ts": ev.triggered_at,
            "last_liquidation_ts": ev.last_ts, "close_ts": ev.closed_at,
            "analysis_anchor_ts": ev.oi_anchor_at,
        }
        if phase == "open":
            ev.open_snapshot = analysis.get("open_snapshot") or _open_analysis_snapshot(analysis)

    def _close(self, status: str, now: float | None = None) -> None:
        from telegram_bot import msg_event_close

        ev = self.event
        if ev is None:
            return
        end_ts = time.time() if now is None else now
        self._closing = (status, end_ts)
        ev.status = status
        ev.closed_at = end_ts
        try:
            ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
            self._apply_pulse_analysis(ev, phase="close", now_ts=end_ts)
            if status == "closed":
                self._start_retest(ev, end_ts)
            flows = []
            if self._trade_enabled and status == "closed":
                anchor = math.floor(end_ts) - 1
                summary = trade_windows(self.state.trade_tapes, anchor, after=False)
                flows = [(ev.id, "close", anchor, json.dumps(summary)),
                         (ev.id, "after", math.ceil(end_ts), None)]
            self.db.finalize_event(ev.to_row(), ev.pending, flows)
        except Exception:
            self._close_failures += 1
            log.exception("failed to finalize event %s (attempt %d)", ev.id, self._close_failures)
            if self._close_failures >= 3:
                raise
            return

        ev.pending.clear()
        self._closing = self.event = None
        self._close_failures = 0
        if (ev.analysis.get("retest") or {}).get("status") == "pending":
            self._retests[ev.id] = (ev.is_night_mode, ev.analysis)
        if flows:
            self._trade_after[ev.id] = math.ceil(end_ts)

        self._log_close(ev, status)
        self._notify(ev.id, "close", self.tg_close,
                     lambda: msg_event_close(ev, status, tz_offset_hours=self.tz_offset))

    def _checkpoint_feeds(self, now: float) -> None:
        try:
            self.state.feed_health.checkpoint(self.db, now)
            self._last_feed_checkpoint = now
        except Exception:
            log.exception("failed to save feed coverage")

    def _save_flow(self, event_id: str, phase: str, anchor: int) -> bool:
        summary = trade_windows(self.state.trade_tapes, anchor, after=phase == "after")
        try:
            self.db.save_trade_flow(event_id, phase, anchor, json.dumps(summary))
        except Exception:
            log.exception("failed to save trade flow for %s (%s)", event_id, phase)
            return False
        return True

    def _start_retest(self, ev: Event, end_ts: float) -> None:
        minutes = min(60, int(self.cfg["scoring"].get("retest_minutes", 10)))
        if minutes <= 0:
            return
        side = ev.analysis["dominant_side"]
        # Anchor prices to the same instrument observed after the event.
        reference = [l for l in ev.liqs if l.exchange == "binance" and l.symbol == "BTCUSDT"
                     and l.side == side]
        if len(reference) < 2:
            reason = "缺少 Binance BTCUSDT 同侧强平价位" if not reference else "同侧价位样本不足"
            ev.analysis["retest"] = {"status": "unavailable", "reason": reason}
            return
        levels = compute_price_cluster(reference, self.cluster_bin_usd)
        start = math.ceil(end_ts / 60) * 60
        ev.analysis["retest"] = {
            "status": "pending", "start_ts": start, "deadline_ts": start + minutes * 60,
            "side": side, "market": "Binance BTCUSDT", "rebound_bps": 5.0,
            "cluster_low": levels["cluster_low"], "cluster_high": levels["cluster_high"],
            "extreme": levels["cluster_low"] if side == "LONG" else levels["cluster_high"],
            "reference_close": ev.analysis.get("usdt_price_close"),
        }

    def _check_retests(self, now: float) -> None:
        for event_id, (night, analysis) in list(self._retests.items()):
            if now < analysis["retest"]["start_ts"] + 60:
                continue
            result = evaluate_retest(analysis["retest"], self.state, now)
            if result is None:
                continue
            self._finish_retest(event_id, result, now)

    def _finish_retest(self, event_id, result, now) -> None:
        from telegram_bot import msg_event_retest
        if event_id not in self._retests:
            return
        night, analysis = self._retests[event_id]
        updated = {**analysis, "retest": result}
        try:
            self.db.update_event_analysis(event_id, json.dumps(updated, ensure_ascii=False))
        except Exception:
            log.exception("failed to save retest for %s", event_id)
            return
        del self._retests[event_id]
        log.info("BTC PULSE RETEST id=%s status=%s", event_id, result["status"])
        deadline = result.get("deadline_ts")
        timely = deadline is not None and now <= deadline + 90
        if result["status"] == "insufficient" or (result["status"] in ("held", "invalidated") and timely):
            trigger_ts = (analysis.get("event_times") or {}).get("trigger_ts")
            self._notify(event_id, "retest", self.tg_close,
                         lambda: msg_event_retest(event_id, result, triggered_at=trigger_ts))

    def _retest_gap_due(self, spec: dict, now: float) -> float | None:
        """First minute that has been closed for 15 seconds and is still absent from memory."""
        start = int(spec["start_ts"] // 60)
        stop = int(spec["deadline_ts"] // 60)
        for minute in range(start, stop):
            if (minute + 1) * 60 + 15 > now:
                return None
            bar = self.state.klines.get_bar("USDT", minute)
            if bar is None or not bar.closed:
                return (minute + 1) * 60 + 15
        return None

    def _prepare_retest_recovery(self, event_id: str, now: float) -> dict | None:
        """Load missing minutes. The caller finishes the retest on the event-loop thread."""
        if event_id not in self._retests or self.collector is None:
            return None
        _, analysis = self._retests[event_id]
        spec = analysis["retest"]
        bars = self.collector.recover_retest_bars(self.db, spec)
        result = evaluate_retest(spec, self.state, now, recovered=bars)
        known = {bar.minute_idx for bar in bars}
        missing = [minute * 60 for minute in range(int(spec["start_ts"] // 60), int(spec["deadline_ts"] // 60))
                   if minute not in known and (minute + 1) * 60 <= now]
        if result:
            return {"result": result}
        if now >= spec["deadline_ts"] + 15 * 60:
            return {"result": {**spec, "status": "insufficient", "result_ts": now, "missing_minutes": missing}}
        return {"missing": missing}

    def _apply_retest_recovery(self, event_id: str, prepared: dict, now: float) -> None:
        if event_id not in self._retests:
            return
        if prepared.get("result"):
            self._finish_retest(event_id, prepared["result"], now)
            return
        _, analysis = self._retests[event_id]
        spec = analysis["retest"]
        missing = prepared.get("missing")
        if missing is None or spec.get("missing_minutes") == missing:
            return
        updated = {**analysis, "retest": {**spec, "missing_minutes": missing}}
        self.db.update_event_analysis(event_id, json.dumps(updated, ensure_ascii=False))
        self._retests[event_id] = (self._retests[event_id][0], updated)

    async def recover_retest_loop(self) -> None:
        retries: dict[str, tuple[float, float]] = {}
        while True:
            now = time.time()
            retries = {key: value for key, value in retries.items() if key in self._retests}
            for event_id, (_, analysis) in list(self._retests.items()):
                spec = analysis["retest"]
                gap_due = self._retest_gap_due(spec, now)
                if gap_due is None:
                    continue
                give_up = spec["deadline_ts"] + 15 * 60
                due, delay = retries.get(event_id, (gap_due, 30.0))
                if now < due and now < give_up:
                    continue
                retries[event_id] = (now + delay, min(1800.0, delay * 2))
                try:
                    prepared = await asyncio.to_thread(self._prepare_retest_recovery, event_id, time.time())
                    if prepared:
                        self._apply_retest_recovery(event_id, prepared, time.time())
                except Exception:
                    log.exception("retest backfill deferred for %s", event_id)
            await asyncio.sleep(5)

    def _log_close(self, ev: Event, status: str) -> None:
        dur = ev.closed_at - ev.triggered_at
        sc = ev.analysis.get("score")
        verdict = ev.analysis.get("verdict")
        fq = (ev.analysis.get("flush_quality") or {}).get("tag")
        log.warning(
            "✅ BTC PULSE %s id=%s dur=%.0fs total=%s peak=%s score=%s verdict=%s flush=%s",
            status.upper(),
            ev.id,
            dur,
            fmt_usd(ev.total),
            fmt_usd(ev.peak),
            sc,
            verdict,
            fq or "-",
        )

    def flush(self, now: float | None = None) -> None:
        started = time.monotonic()
        try:
            if self.pending_liqs:
                self.db.insert_liquidations(self.pending_liqs)
                self.pending_liqs.clear()
            ev = self.event
            if ev and self._closing is None:
                if ev.pending:
                    self.db.add_timeline(ev.pending)
                    ev.pending.clear()
                if now is not None and now - self._last_save >= 10:
                    ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
                    self.db.upsert_event(ev.to_row())
                    self._last_save = now
            self._flush_failures = 0
        except Exception:
            self._flush_failures += 1
            log.exception("database flush failed (attempt %d)", self._flush_failures)
            if self._flush_failures >= 3 or now is None:
                raise
        finally:
            self.last_flush_seconds = time.monotonic() - started

    def shutdown(self) -> None:
        self._checkpoint_feeds(time.time())
        self.flush()
        if self.event:
            if self._closing:
                self._close(*self._closing)
            else:
                self._close("interrupted")
            if self.event:
                raise RuntimeError("event finalization incomplete during shutdown")
