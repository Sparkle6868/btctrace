"""btctrace - BTC 量化分析引擎与脉冲检测器。

核心模块：
1. compute_price_cluster : 统计强平单价格密集区（支撑/阻力真空带）
2. evaluate_exhaustion   : 计算 0~100 接针衰竭评分（ΔOI + Spot/Perp CVD + 基差 + 币本位 + 情绪）
3. compute_magnet_bands  : 历史多空强平分侧聚类 → 上方空/下方多参考磁力带
4. evaluate_precursor    : 触发前暖机前兆分（0~1）
5. evaluate_flush_quality: 收口出清质量研判（开→收演变）
6. build_bedtime_checkup : 01:00 睡前「挂树风险体检」
7. build_morning_report  : 07:00 晨间「夜间复盘与拆对冲指南」
8. BtcPulseDetector      : BTC 专属滑动窗口脉冲检测
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections import deque
from typing import Sequence

from collector import Liq, MarketCollector, MarketState
from config import (
    PARAM_SPEC_MAP,
    fmt_param_value,
    fmt_usd,
    is_in_time_window,
    parse_param_value,
)
from database import Database

log = logging.getLogger("btctrace")


def _clamp01(x: float) -> float:
    return max(0.0, min(1.0, x))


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
    ref_oi_btc: float | None = None,
    now_ts: float | None = None,
    ref_oi_tuple: tuple[float | None, float | None, float | None] | None = None,
) -> dict:
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})
    det_cfg = cfg.get("detection", {})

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
    active_s = int(event_summary.get("active_seconds") or 0)
    dominant = event_summary.get("dominant_side") or ("LONG" if long_usd >= short_usd else "SHORT")

    with state._lock:
        cur_oi = state.oi_global_btc if state.oi_global_btc is not None else state.oi_total_btc
        usdt_basis = state.usdt_basis_pct
        coinm_basis = state.coinm_basis_pct
        usdt_funding = state.usdt_funding_pct
        global_ls = state.global_ls_usdt
        top_ls = state.top_ls_usdt
        cb_prem = state.coinbase_premium_pct
        cur_price = state.current_price()

    basis_pct = usdt_basis if usdt_basis is not None else coinm_basis

    # 1) 全网同口径 ΔOI 维度 (0~35)
    started_at = float(event_summary.get("started_at") or now)
    oi_start, oi_end, oi_change_btc, oi_change_pct = state.global_oi_delta(
        started_at - 15 * 60,
        ref_tuple=ref_oi_tuple,
    )
    if oi_change_pct is None and ref_oi_btc is not None and ref_oi_btc > 0 and cur_oi is not None:
        oi_start = ref_oi_btc
        oi_end = cur_oi
        oi_change_btc = cur_oi - ref_oi_btc
        oi_change_pct = (oi_change_btc / ref_oi_btc) * 100.0

    trend_warning = False
    dim_oi = 0.0
    if oi_change_pct is not None:
        if oi_change_pct < 0:
            dim_oi = 35.0 * _clamp01((-oi_change_pct) / max(0.05, oi_flush_full))
        elif oi_change_pct >= oi_build_warn:
            dim_oi = 0.0
            trend_warning = True
        else:
            dim_oi = 5.0 * (1.0 - oi_change_pct / max(0.01, oi_build_warn))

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
    spot_dump_warning = False
    cb_dump_warning = False
    if flow_5m["spot_bars"] > 0:
        if dominant == "LONG":
            if spot_delta_5m > 0:
                spot_score = 15.0 * max(_clamp01(spot_ratio / 0.12), _clamp01(spot_delta_5m / 2_000_000.0))
            elif spot_ratio <= -0.10 or spot_delta_5m <= -1_500_000.0:
                spot_dump_warning = True
        else:
            if spot_delta_5m < 0:
                spot_score = 15.0 * max(_clamp01((-spot_ratio) / 0.12), _clamp01((-spot_delta_5m) / 2_000_000.0))
            elif spot_ratio >= 0.10 or spot_delta_5m >= 1_500_000.0:
                spot_dump_warning = True

    cb_bonus = 0.0
    if cb_prem is not None:
        if dominant == "LONG":
            if cb_prem > 0:
                cb_bonus = 5.0 * _clamp01(cb_prem / max(0.01, cb_bull))
            elif cb_prem <= cb_bear:
                cb_dump_warning = True
                spot_dump_warning = True
        else:
            if cb_prem < 0:
                cb_bonus = 5.0 * _clamp01((-cb_prem) / max(0.01, abs(cb_bear)))
            elif cb_prem >= cb_bull * 1.5:
                cb_dump_warning = True
                spot_dump_warning = True

    dim_flow_basis = min(30.0, basis_score + spot_score + cb_bonus)

    # 3) 清算成色：币本位参与度 + 规模与脉冲密度 (0~20)
    coinm_share = (coinm_usd / total_usd) if total_usd > 0 else 0.0
    coinm_pts = 12.0 * max(_clamp01(coinm_share / max(0.01, coinm_full_share)), _clamp01(coinm_usd / 250_000.0))
    min_usd = max(1.0, float(det_cfg.get("min_total_usd", 1_500_000)))
    scale_pts = 5.0 * _clamp01(total_usd / (2.0 * min_usd))
    min_act = max(1, int(det_cfg.get("min_active_seconds", 8) or 8))
    density_pts = 3.0 * _clamp01(active_s / min_act)
    dim_liq_quality = min(20.0, coinm_pts + scale_pts + density_pts)

    # 4) 情绪释放与资金费率极值 (0~15)
    dim_crowding = 0.0
    if dominant == "LONG":
        if usdt_funding is not None and usdt_funding < 0:
            dim_crowding += 8.0 * _clamp01((-usdt_funding) / 0.02 + 0.5)
        if global_ls is not None:
            if global_ls <= 1.0:
                dim_crowding += 7.0 * _clamp01((1.15 - global_ls) / 0.45)
            elif global_ls >= crowded_long and (oi_change_pct is not None and oi_change_pct < 0):
                dim_crowding += 6.0 * _clamp01((global_ls - 1.8) / 1.0)
    else:
        if usdt_funding is not None and usdt_funding > 0.015:
            dim_crowding += 8.0 * _clamp01(usdt_funding / 0.04)
        if global_ls is not None:
            if global_ls >= crowded_long:
                dim_crowding += 7.0 * _clamp01((global_ls - 1.8) / 1.0)
            elif global_ls <= crowded_short and (oi_change_pct is not None and oi_change_pct < 0):
                dim_crowding += 6.0
    dim_crowding = min(15.0, dim_crowding)

    raw_score = dim_oi + dim_flow_basis + dim_liq_quality + dim_crowding
    if trend_warning:
        score = round(min(45.0, raw_score), 1)
    else:
        score = round(min(100.0, max(0.0, raw_score)), 1)

    if n_exchanges >= 3:
        resonance_tag = "🌐 三所共振"
    elif n_exchanges == 2:
        resonance_tag = "🔀 双所联动"
    else:
        resonance_tag = "🎯 单所定点插针"

    if trend_warning or (spot_dump_warning and score < 55.0):
        verdict = "trend_danger"
        badge = "🔴 左侧禁区 · 增仓顺势浪"
        if dominant == "LONG":
            advice = (
                "爆仓同时全网持仓量上升或现货/Coinbase 领跌，空头主动推进中，严禁盲目左侧接飞刀（偏右侧顺势 B）。"
            )
        else:
            advice = "空单爆仓同时全网持仓增仓或美国现货追涨，属于真实突破轧空，勿轻易逆势摸顶。"
    elif score >= 65.0:
        verdict = "reversal_watch"
        badge = "🟢 左侧关注 · 杠杆出清针"
        extra_note = "（当前仅单一交易所集中爆仓，假突破插针概率更高）" if n_exchanges == 1 else ""
        if dominant == "LONG":
            advice = f"全网 OI 实质下降且存在现货承接/合约贴水，多头止损盘出清充分，可关注强平密集区企稳后的左侧博弈 (A){extra_note}。"
        else:
            advice = f"空头杠杆集中出清且现货未持续追高，可关注前高/强平密集区滞涨后的左侧回落机会 (A){extra_note}。"
    else:
        verdict = "neutral"
        badge = "🟡 中性观察 · 分歧震荡针"
        advice = "出清证据尚不充分（可能为局部扫损或现货态度不明），建议多看少动，等待二次回踩确认。"

    reasons: list[str] = [resonance_tag]
    if oi_change_pct is not None:
        tag = "出清" if oi_change_pct < -0.2 else ("增仓⚠️" if trend_warning else "走平")
        reasons.append(f"全网OI {oi_change_pct:+.2f}%({tag})")
    if basis_pct is not None:
        reasons.append(f"基差 {basis_pct:+.3f}%")
    if cb_prem is not None:
        reasons.append(f"CB溢价 {cb_prem:+.3f}%")
    if flow_5m["spot_bars"] > 0:
        reasons.append(f"现货5m净买 {fmt_usd(spot_delta_5m)}")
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
        "cb_dump_warning": cb_dump_warning,
        "price_now": cur_price,
        "ref_oi_btc": oi_start,
        "cur_oi_btc": oi_end if oi_end is not None else cur_oi,
        "oi_change_btc": oi_change_btc,
        "oi_change_pct": oi_change_pct,
        "basis_pct": basis_pct,
        "cb_premium_pct": cb_prem,
        "funding_pct": usdt_funding,
        "spot_delta_5m": spot_delta_5m,
        "perp_delta_5m": perp_delta_5m,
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

    rows = db.get_liquidations_range(start_ts, cutoff_end)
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
    return bands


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
) -> dict:
    """评估触发前 N 分钟的暖机强度。高前兆更偏顺势浪，低前兆更偏突发出清针。"""
    now = time.time() if now_ts is None else now_ts
    sc = cfg.get("scoring", {})
    lookback_m = max(2.0, float(sc.get("precursor_lookback_minutes", 10.0)))
    liq_ref = max(50_000.0, float(sc.get("precursor_liq_ref_usd", 500_000.0)))
    oi_build_warn = float(sc.get("oi_build_warn_pct", 0.15))
    basis_full = float(sc.get("basis_overshoot_pct", 0.06))
    cb_bear = float(sc.get("cb_premium_bear_pct", -0.05))
    cb_bull = float(sc.get("cb_premium_bull_pct", 0.03))

    end_ts = float(event_started_at if event_started_at is not None else now)
    start_ts = end_ts - lookback_m * 60.0

    pre_liq_usd = 0.0
    if db is not None:
        for r in db.get_liquidations_range(start_ts, end_ts):
            pre_liq_usd += float(r["notional_usd"] or 0)
    dim_liq = _clamp01(pre_liq_usd / liq_ref)

    oi_start, oi_end, _oi_btc, oi_pct = state.global_oi_delta(start_ts)
    dim_oi = 0.0
    if oi_pct is not None and oi_pct > 0:
        dim_oi = _clamp01(oi_pct / max(0.05, oi_build_warn * 2.0))

    flow = state.klines.window_flow(max(2, int(round(lookback_m))), end_ts)
    spot_d = float(flow.get("spot_delta_usd") or 0.0)
    perp_d = float(flow.get("perp_delta_usd") or 0.0)
    # 多头爆仓前兆：现货/合约净卖；空头轧空前兆：净买。用绝对值取「方向压力」并偏好合约。
    pressure = max(0.0, -min(spot_d, 0.0)) * 0.35 + max(0.0, -min(perp_d, 0.0)) * 0.65
    # 若合约在大举买入而现货也追，同样算压力（轧空预热）
    squeeze = max(0.0, max(spot_d, 0.0)) * 0.35 + max(0.0, max(perp_d, 0.0)) * 0.65
    flow_pressure = max(pressure, squeeze)
    dim_flow = _clamp01(flow_pressure / 8_000_000.0)

    with state._lock:
        basis = state.usdt_basis_pct
        cb_prem = state.coinbase_premium_pct
    dim_tape = 0.0
    if basis is not None:
        # 贴水加深或升水过大都算盘口已热
        dim_tape = max(dim_tape, _clamp01(abs(basis) / max(0.01, basis_full)))
    if cb_prem is not None:
        if cb_prem <= 0:
            dim_tape = max(dim_tape, _clamp01((-cb_prem) / max(0.01, abs(cb_bear))))
        else:
            dim_tape = max(dim_tape, _clamp01(cb_prem / max(0.01, cb_bull * 2.0)))

    # 权重：强平预热 0.35 + OI 增仓 0.30 + 主动流 0.20 + 盘口 0.15
    score = round(
        min(1.0, 0.35 * dim_liq + 0.30 * dim_oi + 0.20 * dim_flow + 0.15 * dim_tape),
        2,
    )
    if score < 0.20:
        label = "偏弱铺垫"
        hint = "触发前暖机弱，更偏突发出清针"
    elif score < 0.45:
        label = "中等铺垫"
        hint = "触发前已有一定加压，需结合衰竭分判断"
    else:
        label = "强铺垫"
        hint = "触发前已持续加压，更偏顺势浪/假出清风险"

    reasons = [
        f"前{lookback_m:.0f}m强平 {fmt_usd(pre_liq_usd)}",
    ]
    if oi_pct is not None:
        reasons.append(f"OI {oi_pct:+.2f}%")
    reasons.append(f"现货净买 {fmt_usd(spot_d)}")
    reasons.append(f"合约净买 {fmt_usd(perp_d)}")
    if basis is not None:
        reasons.append(f"基差 {basis:+.3f}%")
    if cb_prem is not None:
        reasons.append(f"CB {cb_prem:+.3f}%")

    return {
        "score": score,
        "label": label,
        "hint": hint,
        "lookback_minutes": lookback_m,
        "pre_liq_usd": pre_liq_usd,
        "oi_change_pct": oi_pct,
        "spot_delta_usd": spot_d,
        "perp_delta_usd": perp_d,
        "dims": {
            "liq": round(dim_liq, 2),
            "oi": round(dim_oi, 2),
            "flow": round(dim_flow, 2),
            "tape": round(dim_tape, 2),
        },
        "reasons": reasons,
    }


# --------------------------------------------------------------------------
# 5. 收口出清质量研判（开→收演变）
# --------------------------------------------------------------------------
def evaluate_flush_quality(open_snap: dict | None, close_a: dict) -> dict:
    """对比开仓快照与收口分析，给出真/假出清与中途转向等标签。"""
    close_oi = close_a.get("oi_change_pct")
    close_spot = close_a.get("spot_delta_5m")
    close_perp = close_a.get("perp_delta_5m")
    close_trend = bool(close_a.get("trend_warning"))
    close_spot_dump = bool(close_a.get("spot_dump_warning"))
    dominant = close_a.get("dominant_side") or "LONG"

    open_oi = None
    open_trend = False
    if open_snap:
        open_oi = open_snap.get("oi_change_pct")
        open_trend = bool(open_snap.get("trend_warning"))

    spot_lead = False
    if dominant == "LONG":
        spot_lead = (close_spot is not None and close_spot <= -1_000_000.0) or close_spot_dump
        perp_still_dump = close_perp is not None and close_perp <= -3_000_000.0
        oi_flushed = close_oi is not None and close_oi <= -0.15
        oi_building = close_oi is not None and close_oi >= 0.05
    else:
        spot_lead = (close_spot is not None and close_spot >= 1_000_000.0) or close_spot_dump
        perp_still_dump = close_perp is not None and close_perp >= 3_000_000.0
        oi_flushed = close_oi is not None and close_oi <= -0.15
        oi_building = close_oi is not None and close_oi >= 0.05

    turned = (
        open_oi is not None
        and close_oi is not None
        and open_oi >= 0.05
        and close_oi <= -0.05
    )
    stayed_fake = (
        open_oi is not None
        and close_oi is not None
        and open_oi >= 0.0
        and close_oi >= 0.0
    ) or (close_trend and not oi_flushed)

    if turned and not spot_lead:
        tag = "turned_flush"
        badge = "🔄 中途转向 · 开增仓→收出清"
        note = (
            f"开仓 ΔOI {open_oi:+.2f}% → 收口 {close_oi:+.2f}%，杠杆已开始净流出"
            if open_oi is not None and close_oi is not None
            else "开仓偏增仓，收口已转为出清"
        )
        advice = "浪潮后半段出现去杠杆迹象，勿用开仓禁区结论一刀切；可观察密集区是否企稳后再评估左侧。"
    elif oi_flushed and not spot_lead and not close_trend:
        tag = "true_flush"
        badge = "✅ 真出清 · 杠杆回落"
        note = (
            f"收口全网 ΔOI {close_oi:+.2f}%，现货未持续领砸"
            if close_oi is not None
            else "持仓净下降且现货态度尚可"
        )
        advice = "出清证据偏向有效，可关注强平密集区/下方磁力带附近的左侧博弈（仍需二次确认）。"
    elif oi_building or (close_trend and (spot_lead or perp_still_dump)) or stayed_fake:
        tag = "fake_flush"
        badge = "⚠️ 假出清 / 跌不停"
        parts = []
        if close_oi is not None:
            parts.append(f"ΔOI {close_oi:+.2f}%")
        if close_perp is not None:
            parts.append(f"合约5m {fmt_usd(close_perp)}")
        if close_spot is not None:
            parts.append(f"现货5m {fmt_usd(close_spot)}")
        note = " · ".join(parts) if parts else "OI 未降或主动流仍顺势推进"
        advice = "OI 未实质回落或现货/合约仍在顺势砸盘，警惕二次插针；偏右侧顺势，严禁盲目左侧接刀。"
    else:
        tag = "local_sweep"
        badge = "🟡 局部扫损 · 证据不足"
        note = "出清与顺势证据都不充分，更像局部止损潮"
        advice = "多看少动，等待回踩/反抽确认后再决定是否接针。"

    return {
        "tag": tag,
        "badge": badge,
        "note": note,
        "advice": advice,
        "open_oi_change_pct": open_oi,
        "close_oi_change_pct": close_oi,
        "open_trend_warning": open_trend,
        "close_trend_warning": close_trend,
    }


def _open_analysis_snapshot(analysis: dict) -> dict:
    """开仓时冻结关键字段，供收口出清质量对比。"""
    keys = (
        "score",
        "verdict",
        "badge",
        "trend_warning",
        "spot_dump_warning",
        "oi_change_pct",
        "oi_change_btc",
        "spot_delta_5m",
        "perp_delta_5m",
        "basis_pct",
        "cb_premium_pct",
        "precursor",
    )
    return {k: analysis.get(k) for k in keys if k in analysis}


def enrich_pulse_analysis(
    event_summary: dict,
    state: MarketState,
    cfg: dict,
    *,
    db: Database | None = None,
    ref_oi_btc: float | None = None,
    ref_oi_tuple: tuple[float | None, float | None, float | None] | None = None,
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
        ref_oi_btc=ref_oi_btc,
        ref_oi_tuple=ref_oi_tuple,
        now_ts=now,
    )

    magnets = build_magnet_bands(
        db,
        state,
        cfg,
        now_ts=now,
        event_price_low=event_price_low,
        event_price_high=event_price_high,
        end_ts=float(event_summary.get("started_at") or now),
    )
    analysis["magnets"] = magnets

    if phase == "open" or not open_snapshot or not open_snapshot.get("precursor"):
        precursor = evaluate_precursor(
            state,
            db,
            cfg,
            now_ts=now,
            event_started_at=float(event_summary.get("started_at") or now),
        )
    else:
        precursor = open_snapshot.get("precursor") or {}
    analysis["precursor"] = precursor

    if phase == "close":
        fq = evaluate_flush_quality(open_snapshot, analysis)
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
def _aggregate_window_metrics(
    state: MarketState, db: Database | None, start_ts: float, end_ts: float
) -> dict:
    mins = max(1, int(round((end_ts - start_ts) / 60.0)))
    k_flow = state.klines.window_flow(mins, end_ts)
    rows = db.get_metrics_range(start_ts, end_ts) if db is not None else []

    # 如果内存中 1m K 线覆盖率 >= 65%（或 DB 条数更少），优先用高实时度的 KlineStore
    expected_bars = max(5, int(mins * 0.65))
    use_kline = k_flow["spot_bars"] >= expected_bars or k_flow["spot_bars"] >= len(rows)

    if use_kline and (k_flow["spot_bars"] > 0 or k_flow["perp_bars"] > 0):
        res = dict(k_flow)
    elif rows:
        prices = [r["spot_close"] or r["usdt_mark"] for r in rows if (r["spot_close"] or r["usdt_mark"])]
        p_open = prices[0] if prices else None
        p_close = prices[-1] if prices else None
        p_high = max(prices) if prices else None
        p_low = min(prices) if prices else None
        res = {
            "spot_vol_usd": sum(r["spot_vol_usd"] or 0.0 for r in rows),
            "spot_delta_usd": sum(r["spot_delta_usd"] or 0.0 for r in rows),
            "perp_vol_usd": sum(r["perp_vol_usd"] or 0.0 for r in rows),
            "perp_delta_usd": sum(r["perp_delta_usd"] or 0.0 for r in rows),
            "price_open": p_open,
            "price_close": p_close,
            "price_high": p_high,
            "price_low": p_low,
            "price_change_pct": ((p_close / p_open - 1.0) * 100.0 if (p_open and p_close and p_open > 0) else None),
            "spot_change_pct": ((p_close / p_open - 1.0) * 100.0 if (p_open and p_close and p_open > 0) else None),
            "range_pct": ((p_high / p_low - 1.0) * 100.0 if (p_low and p_high and p_low > 0) else None),
            "spot_bars": len(rows),
            "perp_bars": len(rows),
        }
    else:
        res = dict(k_flow)

    # 全网同口径 OI 起点与终点
    oi_start, oi_end, oi_chg_btc, oi_chg_pct = state.global_oi_delta(start_ts)
    if db is not None and (oi_start is None or oi_end is None):
        oi_rows = db.get_metrics_range(start_ts - 3600, end_ts)
        oi_vals = [
            (r["minute_ts"], r["oi_global_btc"] or r["oi_total_btc"])
            for r in oi_rows
            if (r["oi_global_btc"] or r["oi_total_btc"])
        ]
        if oi_vals:
            if oi_start is None:
                before = [v for ts, v in oi_vals if ts <= start_ts]
                oi_start = before[-1] if before else oi_vals[0][1]
            if oi_end is None:
                oi_end = oi_vals[-1][1]
        if oi_end is not None and oi_start is not None and oi_start > 0:
            oi_chg_btc = oi_end - oi_start
            oi_chg_pct = (oi_chg_btc / oi_start) * 100.0

    cb_prem_avg = state.cb_premium_avg(mins / 60.0, end_ts)
    if cb_prem_avg is None and rows:
        cb_vals = [float(r["coinbase_premium_pct"]) for r in rows if r["coinbase_premium_pct"] is not None]
        if cb_vals:
            cb_prem_avg = sum(cb_vals) / len(cb_vals)

    res["oi_start_btc"] = oi_start
    res["oi_end_btc"] = oi_end
    res["oi_change_btc"] = oi_chg_btc
    res["oi_change_pct"] = oi_chg_pct
    res["cb_prem_avg"] = cb_prem_avg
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
        cur_oi = state.oi_global_btc if state.oi_global_btc is not None else (state.oi_total_btc or agg_4h["oi_end_btc"])
        oi_pct_7d = state.oi_7d_percentile()
        oi_bn = state.oi_binance_btc
        oi_bb = state.oi_bybit_btc
        oi_ox = state.oi_okx_btc
        oi_usdt = state.oi_usdt_btc
        oi_usdc = state.oi_usdc_btc
        oi_coinm = state.oi_coinm_btc
        usdt_basis = state.usdt_basis_pct
        coinm_basis = state.coinm_basis_pct
        usdt_funding = state.usdt_funding_pct
        coinm_funding = state.coinm_funding_pct
        bybit_funding = state.bybit_funding_pct
        okx_funding = state.okx_funding_pct
        cb_prem_now = state.coinbase_premium_pct
        cb_price = state.coinbase_price
        global_ls = state.global_ls_usdt
        top_ls = state.top_ls_usdt
        top_ls_coinm = state.top_ls_coinm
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
            risk_factors.append(f"全网总 OI 处于近 7 天 {oi_pct_7d:.0f}% 极高分位（杠杆火药桶偏满）")
    if oi_4h_pct is not None and oi_4h_pct > 0.2:
        buildup = 10.0 * _clamp01(oi_4h_pct / 2.2)
        if range_4h_pct is not None and range_4h_pct < 1.8:
            buildup = min(10.0, buildup * 1.25)
            risk_factors.append(f"近 4h 窄幅横盘({range_4h_pct:.2f}%)下全网 OI 增仓 {oi_4h_pct:+.2f}%（蓄力待变盘）")
        elif oi_4h_pct >= 1.2:
            risk_factors.append(f"近 4h 全网合约持仓快速堆高 {oi_4h_pct:+.2f}%")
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
            f"现货与合约明显背离：4h 现货净卖 {fmt_usd(spot_delta_4h)}，合约净买 {fmt_usd(perp_delta_4h)}（严防夜间砸盘）"
        )
    elif spot_delta_4h > 3_000_000 and perp_delta_4h < 0:
        div_strength = max(_clamp01(spot_delta_4h / 25_000_000.0), _clamp01((spot_ratio - perp_ratio) / 0.12))
        dim_flow = 20.0 * max(0.5, div_strength)
        risk_factors.append(
            f"现货吸筹而合约做空：4h 现货净买 {fmt_usd(spot_delta_4h)}，合约净卖 {fmt_usd(perp_delta_4h)}（严防夜间轧空）"
        )
    else:
        pressure = max(_clamp01(abs(spot_ratio) / 0.10), _clamp01(abs(spot_delta_4h) / 35_000_000.0))
        dim_flow = 15.0 * pressure
        if abs(spot_delta_4h) >= 15_000_000:
            side_txt = "净买入" if spot_delta_4h > 0 else "净卖出"
            risk_factors.append(f"4h 现货单边{side_txt} {fmt_usd(spot_delta_4h)}")

    cb_ref = cb_prem_4h if cb_prem_4h is not None else cb_prem_now
    if cb_ref is not None:
        if cb_ref <= cb_bear or (cb_prem_now is not None and cb_prem_now <= cb_bear * 1.3):
            cb_pts = 10.0 * _clamp01((-cb_ref) / max(0.02, abs(cb_bear) * 1.6))
            dim_flow = min(25.0, dim_flow + max(4.0, cb_pts))
            risk_factors.append(
                f"Coinbase 现货负溢价 ({cb_ref:+.3f}%)，美盘现货偏抛压，凌晨严防砸盘挂树"
            )
        elif cb_ref >= cb_bull * 1.5 and perp_delta_4h < 0:
            dim_flow = min(25.0, dim_flow + 6.0)
            risk_factors.append(f"Coinbase 正溢价 ({cb_ref:+.3f}%) 而合约做空，留意夜间轧空")

    # 3) 散户 vs 大户多空比劈叉 (0~25)
    dim_ls = 0.0
    if global_ls is not None:
        if global_ls >= 1.7:
            dim_ls += 18.0 * _clamp01((global_ls - 1.65) / max(0.4, crowded_long - 1.4))
            if global_ls >= crowded_long:
                risk_factors.append(f"散户账户多空比偏高 ({global_ls:.2f})，散户看多拥挤易成向下洗盘燃料")
        elif global_ls <= 0.95:
            dim_ls += 18.0 * _clamp01((0.95 - global_ls) / max(0.2, 0.95 - crowded_short))
            if global_ls <= crowded_short:
                risk_factors.append(f"散户账户偏空 ({global_ls:.2f})，注意夜间向上插针爆空")
        if top_ls is not None:
            if global_ls >= 1.8 and top_ls <= global_ls * 0.72:
                dim_ls += 7.0
                risk_factors.append(f"大户多空比 ({top_ls:.2f}) 显著低于散户 ({global_ls:.2f})，大户未同步做多")
            elif global_ls <= 0.9 and top_ls >= global_ls * 1.35:
                dim_ls += 7.0
                risk_factors.append(f"大户多空比 ({top_ls:.2f}) 显著高于散户 ({global_ls:.2f})，大户逆散户看多")
    dim_ls = min(25.0, dim_ls)

    # 4) 三所资金费率与期现基差过热 (0~20)
    dim_heat = 0.0
    fr_vals = [abs(x) for x in (usdt_funding, coinm_funding, bybit_funding, okx_funding) if x is not None]
    max_fr = max(fr_vals) if fr_vals else 0.0
    if max_fr > 0.012:
        dim_heat += 12.0 * _clamp01((max_fr - 0.012) / 0.035)
        if max_fr >= 0.025:
            risk_factors.append(
                f"多所资金费率偏热 (BN {usdt_funding or 0:+.4f}% / BB {bybit_funding or 0:+.4f}% / OKX {okx_funding or 0:+.4f}%)"
            )
    max_basis = max(abs(usdt_basis or 0.0), abs(coinm_basis or 0.0))
    if max_basis > 0.04:
        dim_heat += 8.0 * _clamp01((max_basis - 0.04) / 0.08)
        if max_basis >= 0.07:
            risk_factors.append(f"期现基差偏离 ({usdt_basis or 0:+.3f}%)")
    dim_heat = min(20.0, dim_heat)

    fragility = round(min(100.0, max(0.0, dim_oi + dim_flow + dim_ls + dim_heat)), 1)

    if fragility >= 65.0:
        risk_level = "high"
        badge = "🔴 高危「挂树」夜"
        advice = (
            "今晚属于高脆弱变盘格局，美股下半场与凌晨流动性稀薄时段极易出现大级别插针或单边甩脱。\n"
            "👉 行动建议：强烈建议平掉手头敞口「空仓睡觉」（比开对冲锁仓更省心安全）！"
        )
    elif fragility >= 38.0:
        risk_level = "medium"
        badge = "🟡 中危分歧夜"
        advice = (
            "盘面存在一定杠杆堆积或结构分歧。\n"
            "👉 行动建议：优先减仓轻仓；若不愿空仓留有头寸，睡前务必挂好硬止损或用对冲锁住净敞口。"
        )
    else:
        risk_level = "low"
        badge = "🟢 低危平稳夜"
        advice = (
            "当前杠杆水位、资金费率与现货流向相对温和，暂无极端单边拥挤信号。\n"
            "👉 行动建议：可按计划休息，留仓仍需带好夜间防插针止损。"
        )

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
    liq_rows = db.get_liquidations_range(start_ts, now) if db is not None else []
    ev_rows = db.get_events_range(start_ts, now) if db is not None else []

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
        price_now = state.current_price() or agg.get("price_close")
        basis_now = state.usdt_basis_pct
        funding_now = state.usdt_funding_pct
        cb_prem_now = state.coinbase_premium_pct
        global_ls = state.global_ls_usdt
        top_ls = state.top_ls_usdt

    min_night_liq = max(1_000_000.0, float(det_cfg.get("min_total_usd", 1_500_000)))
    cb_ref = cb_prem_avg if cb_prem_avg is not None else cb_prem_now
    same_dir_spot = (
        (price_chg >= 0.4 and spot_delta > 0)
        or (price_chg <= -0.4 and spot_delta < 0)
        or (cb_ref is not None and ((price_chg >= 0.8 and cb_ref >= 0.03) or (price_chg <= -0.8 and cb_ref <= -0.03)))
    )

    if (
        (total_liq_usd >= min_night_liq and oi_chg_pct is not None and oi_chg_pct <= -0.35)
        or (total_liq_usd >= 2.0 * min_night_liq and (oi_chg_pct is None or oi_chg_pct <= 0.05) and not same_dir_spot)
    ):
        regime = "perp_flush"
        regime_badge = "🧹 夜间合约洗盘 / 杠杆出清"
        hedge_hint = (
            "夜间波动主要由合约连环强平驱动、杠杆明显出清，现货并未持续单边砸盘/追买。\n"
            "👉 拆对冲参考：若昨晚开了对冲锁仓，不宜在情绪极点全平，可关注下方多单强平密集区支撑或上方空单强平密集区阻力，在反抽/回踩确认企稳后优先平掉保护边。"
        )
    elif (abs(price_chg) >= 0.8 and same_dir_spot and (oi_chg_pct is None or oi_chg_pct >= -0.2)) or (
        abs(price_chg) >= 1.5 and same_dir_spot
    ):
        regime = "spot_trend"
        dir_txt = "上涨" if price_chg > 0 else "下跌"
        regime_badge = f"📈 现货驱动真{dir_txt}趋势" if price_chg > 0 else f"📉 现货驱动真{dir_txt}趋势"
        hedge_hint = (
            f"夜间现货主动流与价格方向一致且持仓未大幅流出，属于真实趋势{dir_txt}！\n"
            "👉 拆对冲参考：若昨晚锁了对冲，千万不要因为“跌多/涨多了”急着平掉顺势保护边去死扛逆势单，优先在反弹/回踩乏力处先砍逆势亏损端。"
        )
    elif amp < 1.5 and total_liq_usd < min_night_liq:
        regime = "quiet_chop"
        regime_badge = "😴 夜间缩量窄幅横盘"
        oi_note = ""
        if oi_chg_pct is not None and oi_chg_pct >= 0.5:
            oi_note = f"（但 OI 静默增仓 {oi_chg_pct:+.2f}%，留意 08:00 费率结算与早盘变盘！）"
        hedge_hint = (
            f"夜间振幅仅 {amp:.2f}%、强平清淡{oi_note}。\n"
            "👉 拆对冲参考：目前无明显单边趋势压力，可根据早盘 08:00 后现货主动方向与日内关键位从容拆仓。"
        )
    else:
        regime = "mixed_volatility"
        regime_badge = "⚡ 夜间双向剧烈博弈"
        hedge_hint = (
            "夜间多空拉锯明显或出现天地针切换，结构暂不完全一边倒。\n"
            "👉 拆对冲参考：紧盯夜间多/空强平密集带作为日内边界，突破或跌破密集区后再顺边解除对冲。"
        )

    return {
        "start_ts": start_ts,
        "end_ts": now,
        "hours": lookback_h,
        "price_open": agg.get("price_open"),
        "price_close": price_now,
        "price_high": agg.get("price_high"),
        "price_low": agg.get("price_low"),
        "price_change_pct": agg.get("price_change_pct"),
        "range_pct": agg.get("range_pct"),
        "oi_start_btc": agg.get("oi_start_btc"),
        "oi_end_btc": agg.get("oi_end_btc"),
        "oi_change_btc": oi_chg_btc,
        "oi_change_pct": oi_chg_pct,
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
        self.items: deque[Liq] = deque()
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
        self.items.append(liq)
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

        sec = int(liq.ts)
        self.second_counts[sec] = self.second_counts.get(sec, 0) + 1

    def expire(self, now: float) -> None:
        cutoff = now - self.seconds
        while self.items and self.items[0].arrival < cutoff:
            l = self.items.popleft()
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

            sec = int(l.ts)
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

    def avg_per_minute(self, now: float, window_s: float, min_minutes: int) -> float | None:
        cur = int(now // 60)
        self._prune(cur)
        cutoff = cur - math.ceil(window_s / 60)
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
        ref_oi_btc: float | None = None,
        ref_oi_tuple: tuple[float | None, float | None, float | None] | None = None,
    ) -> None:
        self.id = eid
        self.status = "open"
        self.trigger_reason = trigger_reason
        self.is_night_mode = is_night_mode
        self.started_at: float | None = None
        self.last_ts: float | None = None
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
        self.ref_oi_btc = ref_oi_btc
        self.ref_oi_tuple = ref_oi_tuple
        self.cluster: dict = {}
        self.analysis: dict = {}
        self.open_snapshot: dict | None = None

    def add(self, l: Liq) -> None:
        if self.started_at is None:
            self.started_at = l.ts
        self.last_ts = l.ts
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

        self.active_secs.add(int(l.ts))
        self.liqs.append(l)
        if self.tl_count < self.max_tl:
            self.pending.append(
                (self.id, l.ts, l.symbol, l.market, l.side, l.price, l.qty_btc, l.notional_usd, l.exchange)
            )
            self.tl_count += 1

    @property
    def n_exchanges(self) -> int:
        return sum(1 for v in (self.binance, self.bybit, self.okx) if v > 1e-6)

    def summary_dict(self) -> dict:
        return {
            "id": self.id,
            "started_at": self.started_at,
            "ended_at": self.last_ts,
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

        src_det = (base_cfg or cfg)["detection"]
        src_sch = (base_cfg or cfg)["schedule"]
        self.base_params: dict[str, int | float | str | bool] = {}
        for spec in PARAM_SPEC_MAP.values():
            raw = src_det[spec.key] if spec.section == "detection" else src_sch[spec.key]
            self.base_params[spec.key] = parse_param_value(spec, raw)

        d = cfg["detection"]
        sch = cfg["schedule"]
        self.window_s = float(d["window_seconds"])
        self.min_total = float(d["min_total_usd"])
        self.night_mult = float(d["night_multiplier"])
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
        self.sleep_window = str(sch.get("sleep_window", "01:30-07:00"))
        self.night_mute = bool(sch.get("night_mute_alerts", False))
        self.lookback_hours = float(sch.get("overnight_lookback_hours", 6.0))

        self.store_all = bool(cfg["storage"].get("store_all_liquidations", True))
        self.tg_open = bool(cfg["telegram"].get("notify_on_open", True))
        self.tg_close = bool(cfg["telegram"].get("notify_on_close", True))

        self.overrides: set[str] = set()
        self.window = BtcRollingWindow(self.window_s)
        self.baseline = Baseline(self.base_min)
        self.event: Event | None = None
        self.pending_liqs: list[tuple] = []
        self.msg_count = 0
        self.started = time.time()
        self.last_msg = 0.0
        self._last_save = 0.0
        self._last_eid = ""
        self._eid_seq = 0
        self._tasks: set[asyncio.Task] = set()

    def effective_min_usd(self, now: float | None = None) -> tuple[float, bool]:
        ts = time.time() if now is None else now
        is_night = is_in_time_window(ts, self.sleep_window, self.tz_offset)
        eff = self.min_total * (self.night_mult if is_night else 1.0)
        return eff, is_night

    def end_usd_for(self, is_night: bool) -> float:
        base = self.min_total * (self.night_mult if is_night else 1.0)
        return base * self.end_ratio

    def get_params(self) -> dict[str, int | float | str | bool]:
        return {
            "min_total_usd": self.min_total,
            "night_multiplier": self.night_mult,
            "min_active_seconds": self.min_active_s,
            "window_seconds": self.window_s,
            "baseline_multiplier": self.mult,
            "baseline_minutes": self.base_min,
            "min_baseline_minutes": self.min_base_min,
            "end_ratio": self.end_ratio,
            "quiet_seconds": self.quiet,
            "bedtime_report_time": self.bedtime_time,
            "morning_report_time": self.morning_time,
            "sleep_window": self.sleep_window,
            "overnight_lookback_hours": self.lookback_hours,
            "night_mute_alerts": self.night_mute,
        }

    def _set_param_attr(self, key: str, val, now: float | None = None) -> None:
        spec = PARAM_SPEC_MAP[key]
        if key == "window_seconds":
            self.window_s = float(val)
            self.window.seconds = float(val)
        elif key == "min_total_usd":
            self.min_total = float(val)
        elif key == "night_multiplier":
            self.night_mult = float(val)
        elif key == "min_active_seconds":
            self.min_active_s = int(val)
        elif key == "baseline_multiplier":
            self.mult = float(val)
        elif key == "baseline_minutes":
            self.base_min = int(val)
            self.baseline.resize(int(val), now=now)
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
        elif key == "sleep_window":
            self.sleep_window = str(val)
        elif key == "overnight_lookback_hours":
            self.lookback_hours = float(val)
        elif key == "night_mute_alerts":
            self.night_mute = bool(val)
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
                self.db.delete_settings(keys=["scheduler.last_bedtime_date"])
            if "morning_report_time" in validated:
                self.db.delete_settings(keys=["scheduler.last_morning_date"])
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

    def load_persisted_params(self) -> list[str]:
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
        self.window.add(liq)
        self.baseline.add(liq.arrival, liq.notional_usd)
        if self.store_all:
            self.pending_liqs.append(liq.row())
        if self.event:
            self.event.add(liq)

    def tick(self, now: float) -> None:
        self.window.expire(now)
        w = self.window
        ev = self.event
        if ev is None:
            reason = self._should_trigger(now)
            if reason is not None:
                self._open(now, reason)
        else:
            ev.peak = max(ev.peak, w.total)
            if w.total >= self.end_usd_for(ev.is_night_mode):
                ev.last_hot = now
            elif now - ev.last_hot >= self.quiet:
                self._close("closed", now=now)
        self.flush(now)

    def _should_trigger(self, now: float) -> str | None:
        w = self.window
        eff_min, _ = self.effective_min_usd(now)
        base = (
            None
            if self.mult <= 0
            else self.baseline.avg_per_minute(now, self.window_s, self.min_base_min)
        )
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

    def _notify(self, enabled: bool, is_night: bool, build) -> None:
        if not (self.notifier and enabled):
            return
        if is_night and self.night_mute:
            log.info("sleep_window mute active -> telegram notification suppressed")
            return
        try:
            self.notifier.send(build())
        except Exception:
            log.exception("failed to build/send telegram message")

    def _open(self, now: float, reason: str) -> None:
        from telegram_bot import msg_event_open

        w = self.window
        _, is_night = self.effective_min_usd(now)
        eid = self._next_event_id(now)
        first_ts = w.items[0].ts if w.items else now
        ref_oi_tuple = self.state.oi_tuple_at_or_before(first_ts - 15 * 60)
        if ref_oi_tuple is None:
            ref_oi_tuple = self.state.oi_tuple_at_or_before(first_ts) or self.state.latest_oi_tuple()
        ref_oi = self.state.oi_at_or_before(first_ts - 15 * 60)
        if ref_oi is None:
            ref_oi = self.state.oi_at_or_before(first_ts) or self.state.oi_global_btc or self.state.oi_total_btc

        ev = Event(
            eid,
            w.total,
            reason,
            is_night,
            now,
            self.max_tl,
            ref_oi_btc=ref_oi,
            ref_oi_tuple=ref_oi_tuple,
        )
        for l in list(w.items):
            ev.add(l)
        ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
        self.event = ev

        log.warning(
            "🚨 BTC PULSE OPEN id=%s reason=%s night=%s window=%s long=%.0f%% secs=%d (BN=%s BB=%s OKX=%s)",
            eid,
            reason,
            is_night,
            fmt_usd(w.total),
            (100.0 * w.long / w.total) if w.total else 0.0,
            w.active_seconds,
            fmt_usd(w.binance),
            fmt_usd(w.bybit),
            fmt_usd(w.okx),
        )

        # 若在 asyncio 事件循环中且有 collector，异步刷新实时多所 OI/基差后再发 OPEN 卡片（最多等 3s）
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is not None and self.collector is not None:
            self._apply_pulse_analysis(ev, phase="open", now_ts=now)
            self.db.upsert_event(ev.to_row())
            task = loop.create_task(self._enrich_and_notify_open(ev, now))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        else:
            self._apply_pulse_analysis(ev, phase="open", now_ts=now)
            self.db.upsert_event(ev.to_row())
            self._notify(self.tg_open, ev.is_night_mode, lambda: msg_event_open(ev, self.window_s))

    def _apply_pulse_analysis(self, ev: Event, *, phase: str, now_ts: float) -> None:
        """开/收口统一enrich：衰竭分 + 磁力带 + 前兆 +（收口）出清质量。"""
        c = ev.cluster or {}
        analysis = enrich_pulse_analysis(
            ev.summary_dict(),
            self.state,
            self.cfg,
            db=self.db,
            ref_oi_btc=ev.ref_oi_btc,
            ref_oi_tuple=ev.ref_oi_tuple,
            now_ts=now_ts,
            phase=phase,
            open_snapshot=ev.open_snapshot,
            event_price_low=c.get("price_low"),
            event_price_high=c.get("price_high"),
        )
        ev.analysis = analysis
        if phase == "open":
            ev.open_snapshot = analysis.get("open_snapshot") or _open_analysis_snapshot(analysis)

    async def _enrich_and_notify_open(self, ev: Event, open_ts: float) -> None:
        from telegram_bot import msg_event_open

        loop = asyncio.get_running_loop()
        try:
            if self.collector is not None:
                fut = loop.run_in_executor(None, self.collector.poll_fast, 8.0)
                try:
                    await asyncio.wait_for(asyncio.shield(fut), 3.0)
                except asyncio.TimeoutError:
                    log.debug("open fast REST poll slow (>3s), sending with cached state")
                except Exception as e:
                    log.debug("open fast REST poll error: %s", e)
            if ev.status == "open":
                ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
                self._apply_pulse_analysis(ev, phase="open", now_ts=time.time())
                self.db.upsert_event(ev.to_row())
            self._notify(self.tg_open, ev.is_night_mode, lambda: msg_event_open(ev, self.window_s))
        except asyncio.CancelledError:
            self._notify(self.tg_open, ev.is_night_mode, lambda: msg_event_open(ev, self.window_s))
            raise
        except Exception:
            log.exception("enrich_and_notify_open failed")
            self._notify(self.tg_open, ev.is_night_mode, lambda: msg_event_open(ev, self.window_s))

    def _close(self, status: str, now: float | None = None) -> None:
        from telegram_bot import msg_event_close

        ev = self.event
        if ev is None:
            return
        ev.status = status
        self.event = None
        end_ts = time.time() if now is None else now
        try:
            if ev.pending:
                self.db.add_timeline(ev.pending)
                ev.pending.clear()
            ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
            self._apply_pulse_analysis(ev, phase="close", now_ts=end_ts)
            self.db.upsert_event(ev.to_row())
        except Exception:
            log.exception("failed to finalize event %s", ev.id)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if status == "closed" and loop is not None and self.collector is not None:
            task = loop.create_task(self._finalize_and_notify_close(ev, status, end_ts))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        else:
            self._log_close(ev, status)
            self._notify(self.tg_close, ev.is_night_mode, lambda: msg_event_close(ev, status))

    async def _finalize_and_notify_close(self, ev: Event, status: str, end_ts: float) -> None:
        from telegram_bot import msg_event_close

        loop = asyncio.get_running_loop()
        try:
            if self.collector is not None:
                fut = loop.run_in_executor(None, self.collector.poll_fast, 5.0)
                try:
                    await asyncio.wait_for(asyncio.shield(fut), 3.0)
                except Exception:
                    pass
            ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
            self._apply_pulse_analysis(ev, phase="close", now_ts=time.time())
            self.db.upsert_event(ev.to_row())
        except asyncio.CancelledError:
            self._log_close(ev, status)
            self._notify(self.tg_close, ev.is_night_mode, lambda: msg_event_close(ev, status))
            raise
        except Exception:
            log.exception("finalize_and_notify_close failed")
        self._log_close(ev, status)
        self._notify(self.tg_close, ev.is_night_mode, lambda: msg_event_close(ev, status))

    def _log_close(self, ev: Event, status: str) -> None:
        dur = (ev.last_ts or 0.0) - (ev.started_at or 0.0)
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
        try:
            if self.pending_liqs:
                self.db.insert_liquidations(self.pending_liqs)
                self.pending_liqs.clear()
            ev = self.event
            if ev:
                if ev.pending:
                    self.db.add_timeline(ev.pending)
                    ev.pending.clear()
                if now is not None and now - self._last_save >= 10:
                    ev.cluster = compute_price_cluster(ev.liqs, self.cluster_bin_usd)
                    self.db.upsert_event(ev.to_row())
                    self._last_save = now
        except Exception:
            log.exception("database flush failed")

    async def drain(self) -> None:
        tasks = list(self._tasks)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def shutdown(self) -> None:
        self.flush()
        if self.event:
            self._close("interrupted")
