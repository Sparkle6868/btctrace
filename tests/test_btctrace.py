import asyncio
import io
import json
import os
import sqlite3
import subprocess
import sys
import threading
import tempfile
import time
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import analyzer as az  # noqa: E402
import btctrace as bt  # noqa: E402
import collector as col  # noqa: E402
import config as cfg_mod  # noqa: E402
import database as db_mod  # noqa: E402
import telegram_bot as tg  # noqa: E402


def _make_cfg(db_path: str) -> dict:
    cfg = {k: dict(v) for k, v in cfg_mod.DEFAULTS.items()}
    cfg["storage"]["path"] = db_path
    cfg["telegram"]["enabled"] = False
    return cfg


def _ts_utc8(year: int, month: int, day: int, hour: int, minute: int = 0) -> float:
    tz8 = timezone(timedelta(hours=8))
    return datetime(year, month, day, hour, minute, tzinfo=tz8).timestamp()


class TestUnitAndCoinMMath(unittest.TestCase):
    def test_force_order_filters_altcoins_and_computes_coinm_and_usdm(self) -> None:
        # Altcoin dropped
        alt_msg = {
            "e": "forceOrder",
            "o": {"s": "ETHUSDT", "S": "SELL", "ap": "3000", "z": "10", "T": 1700000000000},
        }
        self.assertIsNone(col.parse_btc_force_order(alt_msg))
        alt_msg["o"]["s"] = "BTCDOMUSDT"
        self.assertIsNone(col.parse_btc_force_order(alt_msg))

        # Coin-M BTCUSD_PERP: 1 contract = $100
        coinm_msg = {
            "e": "forceOrder",
            "o": {"s": "BTCUSD_PERP", "S": "SELL", "ap": "60000", "z": "250", "T": 1700000000000},
        }
        liq_cm = col.parse_btc_force_order(coinm_msg)
        self.assertIsNotNone(liq_cm)
        self.assertEqual(liq_cm.market, "COINM")
        self.assertEqual(liq_cm.side, "LONG")
        self.assertAlmostEqual(liq_cm.notional_usd, 25_000.0)
        self.assertAlmostEqual(liq_cm.qty_btc, 25_000.0 / 60_000.0)

        # USD-M BTCUSDC: notional = price * qty
        usdc_msg = {
            "e": "forceOrder",
            "o": {"s": "BTCUSDC", "S": "BUY", "ap": "61000", "z": "2.5", "T": 1700000001000},
        }
        liq_uc = col.parse_btc_force_order(usdc_msg)
        self.assertIsNotNone(liq_uc)
        self.assertEqual(liq_uc.market, "USDC")
        self.assertEqual(liq_uc.side, "SHORT")
        self.assertAlmostEqual(liq_uc.notional_usd, 152_500.0)
        self.assertAlmostEqual(liq_uc.qty_btc, 2.5)

    def test_kline_coinm_vs_spot_and_inplace_overwrite(self) -> None:
        # Coin-M WS kline uses v & V * $100
        cm_ws = {
            "e": "kline",
            "s": "BTCUSD_PERP",
            "k": {
                "t": 1700000040000,
                "o": "60000", "h": "60100", "l": "59950", "c": "60050",
                "v": "200", "V": "125", "q": "0.33", "Q": "0.20",
            },
        }
        venue, bar1 = col.parse_kline_ws(cm_ws, forced_venue="COINM")
        self.assertEqual(venue, "COINM")
        self.assertAlmostEqual(bar1.vol_usd, 20_000.0)
        self.assertAlmostEqual(bar1.taker_buy_usd, 12_500.0)
        self.assertAlmostEqual(bar1.delta_usd, 5_000.0)  # 2*12500 - 20000

        # Spot WS kline uses q & Q
        sp_ws_1 = {
            "e": "kline",
            "s": "BTCUSDT",
            "k": {
                "t": 1700000040000,
                "o": "60000", "h": "60080", "l": "59980", "c": "60020",
                "v": "10", "V": "6", "q": "600000", "Q": "350000",
            },
        }
        sp_ws_2 = {
            "e": "kline",
            "s": "BTCUSDT",
            "k": {
                "t": 1700000040000,
                "o": "60000", "h": "60090", "l": "59980", "c": "60060",
                "v": "15", "V": "10", "q": "900000", "Q": "600000", "x": True,
            },
        }
        store = col.KlineStore()
        with mock.patch.object(col.time, "time", side_effect=[1700000050.0, 1700000060.0]):
            v1, sb1 = col.parse_kline_ws(sp_ws_1, forced_venue="SPOT")
            v2, sb2 = col.parse_kline_ws(sp_ws_2, forced_venue="SPOT")
        store.upsert(v1, sb1)
        store.upsert(v2, sb2)  # same minute_idx -> overwrite in place, not sum!
        forming = store.window_flow(5, now_ts=1700000090.0)
        self.assertEqual(forming["spot_bars"], 0)
        flow = store.window_flow(5, now_ts=1700000100.0)
        self.assertAlmostEqual(flow["spot_vol_usd"], 900_000.0)
        self.assertAlmostEqual(flow["spot_delta_usd"], 300_000.0)

        # REST kline parsing
        rest_cm = col.parse_kline_rest([1700000040000, "60000", "60100", "59900", "60050", "500", 0, "0.8", 10, "300", "0.5", "0"], "COINM")
        self.assertAlmostEqual(rest_cm.vol_usd, 50_000.0)
        self.assertAlmostEqual(rest_cm.taker_buy_usd, 30_000.0)
        self.assertAlmostEqual(rest_cm.delta_usd, 10_000.0)

        rest_sp = col.parse_kline_rest([1700000040000, "60000", "60100", "59900", "60050", "10", 0, "600000", 10, "7", "420000", "0"], "SPOT")
        self.assertAlmostEqual(rest_sp.vol_usd, 600_000.0)
        self.assertAlmostEqual(rest_sp.taker_buy_usd, 420_000.0)
        self.assertAlmostEqual(rest_sp.delta_usd, 240_000.0)


class TestExhaustionAndClusters(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = _make_cfg(str(Path(self.tmp.name) / "t.db"))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_price_cluster_finds_dense_3bin_zone(self) -> None:
        t0 = 1_700_000_000.0
        liqs = [
            col.Liq(t0, t0, "BTCUSDT", "USDT", "LONG", 60500.0, 1.0, 60_500.0),
            col.Liq(t0, t0, "BTCUSDT", "USDT", "LONG", 60110.0, 4.0, 240_000.0),
            col.Liq(t0, t0, "BTCUSDC", "USDC", "LONG", 60160.0, 5.0, 300_000.0),
            col.Liq(t0, t0, "BTCUSD_PERP", "COINM", "LONG", 60215.0, 3.0, 180_000.0),
            col.Liq(t0, t0, "BTCUSDT", "USDT", "LONG", 59900.0, 1.0, 59_900.0),
        ]
        cl = az.compute_price_cluster(liqs, bin_usd=50.0)
        self.assertAlmostEqual(cl["cluster_low"], 60110.0)
        self.assertAlmostEqual(cl["cluster_high"], 60215.0)
        self.assertAlmostEqual(cl["cluster_usd"], 720_000.0)
        self.assertGreater(cl["cluster_share_pct"], 80.0)

    def test_exhaustion_scenario_a_reversal_vs_scenario_b_falling_knife(self) -> None:
        now = 1_700_000_000.0
        cur_min = int(now // 60)

        # Scenario A: Classic Left-Side Wick
        st_a = col.MarketState()
        st_a.record_oi_snapshot(now - 930, 80_000.0, 20_000.0, 30_000.0)  # 130,000
        st_a.record_oi_snapshot(now, 79_200.0, 19_800.0, 29_700.0)        # 128,700 (-1.0%)
        with st_a._lock:
            st_a.usdt_basis_pct = -0.08
            st_a.usdt_funding_pct = -0.006
            st_a.global_ls_usdt = 0.95
        for m in range(cur_min - 4, cur_min + 1):
            st_a.klines.upsert("SPOT", col.Bar1m(m, 60100, 60200, 60000, 60150, 4_000_000.0, 3_250_000.0, 2_500_000.0 / 5.0))
        st_a.record_field("global_ls_usdt", st_a.global_ls_usdt, now, now)
        ev_a = {
            "started_at": now - 20, "total_usd": 1_200_000.0, "long_usd": 1_150_000.0,
            "short_usd": 50_000.0, "coinm_usd": 250_000.0, "active_seconds": 10, "dominant_side": "LONG",
        }
        st_a.record_quotes(now, {
            "usdt_basis_pct": st_a.usdt_basis_pct, "usdt_funding_pct": st_a.usdt_funding_pct,
        })
        res_a = az.evaluate_exhaustion(ev_a, st_a, self.cfg, now_ts=now)
        self.assertGreaterEqual(res_a["score"], 65.0)
        self.assertEqual(res_a["verdict"], "reversal_watch")
        self.assertFalse(res_a["trend_warning"])

        # Scenario B: Falling Knife (OI increases +0.4%, Spot dumping)
        st_b = col.MarketState()
        st_b.record_oi_snapshot(now - 930, 80_000.0, 20_000.0, 30_000.0)  # 130,000
        st_b.record_oi_snapshot(now, 80_350.0, 20_050.0, 30_120.0)        # 130,520 (+0.4%)
        with st_b._lock:
            st_b.usdt_basis_pct = 0.02
            st_b.usdt_funding_pct = 0.015
            st_b.global_ls_usdt = 2.6
        for m in range(cur_min - 4, cur_min + 1):
            st_b.klines.upsert("SPOT", col.Bar1m(m, 60500, 60550, 59900, 59950, 4_000_000.0, 1_400_000.0, -1_200_000.0))
        st_b.record_field("global_ls_usdt", st_b.global_ls_usdt, now, now)
        ev_b = {
            "started_at": now - 20, "total_usd": 1_200_000.0, "long_usd": 1_150_000.0,
            "short_usd": 50_000.0, "coinm_usd": 100_000.0, "active_seconds": 9, "dominant_side": "LONG",
        }
        st_b.record_quotes(now, {
            "usdt_basis_pct": st_b.usdt_basis_pct, "usdt_funding_pct": st_b.usdt_funding_pct,
        })
        res_b = az.evaluate_exhaustion(ev_b, st_b, self.cfg, now_ts=now)
        self.assertTrue(res_b["trend_warning"])
        self.assertTrue(res_b["spot_dump_warning"])
        self.assertEqual(res_b["verdict"], "trend_danger")

    def test_badge_follows_evidence_not_the_55_point_cliff(self) -> None:
        now = 1_700_000_000.0
        minute = int(now // 60)

        def score(oi_end: float, spot_delta: float, *, side: str = "LONG", funding: float = 0.0,
                  ls: float | None = None) -> dict:
            state = col.MarketState()
            state.record_oi_snapshot(now - 930, 100_000.0, None, None)
            state.record_oi_snapshot(now, oi_end, None, None)
            state.record_quotes(now, {"usdt_basis_pct": -0.08 if side == "LONG" else 0.08, "usdt_funding_pct": funding})
            if ls is not None:
                state.record_field("global_ls_usdt", ls, now, now)
            for offset in range(4, 0, -1):
                state.klines.upsert("SPOT", col.Bar1m(
                    minute - offset, 60_000, 60_100, 59_900, 60_000, 4_000_000, 0, spot_delta / 4,
                ))
            event = {
                "started_at": now - 20, "total_usd": 2_000_000.0, "long_usd": 1_900_000.0,
                "short_usd": 100_000.0, "coinm_usd": 400_000.0, "active_seconds": 10,
                "dominant_side": side,
            }
            return az.evaluate_exhaustion(event, state, self.cfg, now_ts=now)

        dumped = score(99_000.0, -2_000_000.0, funding=-0.04, ls=0.7)
        self.assertGreaterEqual(dumped["score"], 65.0)
        self.assertEqual(dumped["verdict"], "trend_danger")
        self.assertIn("可比 OI 下降", dumped["advice"])
        self.assertNotIn("未达到增仓阈值", dumped["advice"])

        tiny = score(99_990.0, 2_000_000.0, funding=-0.04, ls=0.7)
        self.assertGreaterEqual(tiny["score"], 65.0)
        self.assertEqual(tiny["verdict"], "neutral")
        self.assertGreater(tiny["oi_change_pct"], -az.OI_FLUSH_PCT)

        ordinary = score(100_000.0, 0.0, funding=-0.005)
        self.assertEqual(ordinary["dims"]["crowding"], 0.0)
        saturated = score(100_000.0, 0.0, funding=-0.04)
        self.assertEqual(saturated["dims"]["crowding"], 8.0)
        short_side = score(99_000.0, -2_000_000.0, side="SHORT", funding=0.04)
        self.assertEqual(short_side["dims"]["crowding"], 8.0)
        short_flat = score(99_000.0, -2_000_000.0, side="SHORT", funding=0.01, ls=0.65)
        self.assertLess(short_flat["dims"]["crowding"], 6.0)
        self.assertGreater(short_flat["dims"]["crowding"], 0.0)

    def test_magnet_bands_split_above_short_and_below_long(self) -> None:
        price = 60_000.0
        liqs = [
            # historical shorts above mark -> upper magnet
            {"side": "SHORT", "price": 60_820.0, "notional_usd": 180_000.0},
            {"side": "SHORT", "price": 60_860.0, "notional_usd": 220_000.0},
            {"side": "SHORT", "price": 60_900.0, "notional_usd": 200_000.0},
            # historical longs below mark -> lower magnet
            {"side": "LONG", "price": 59_120.0, "notional_usd": 150_000.0},
            {"side": "LONG", "price": 59_160.0, "notional_usd": 250_000.0},
            {"side": "LONG", "price": 59_200.0, "notional_usd": 180_000.0},
            # inside current pin range — must be ignored for magnets
            {"side": "LONG", "price": 59_980.0, "notional_usd": 900_000.0},
            {"side": "SHORT", "price": 60_020.0, "notional_usd": 800_000.0},
        ]
        bands = az.compute_magnet_bands(
            liqs,
            price,
            bin_usd=50.0,
            min_side_usd=200_000.0,
            event_price_low=59_900.0,
            event_price_high=60_100.0,
        )
        self.assertTrue(bands["upper_short"]["available"])
        self.assertTrue(bands["lower_long"]["available"])
        self.assertGreaterEqual(bands["upper_short"]["cluster_low"], 60_100.0)
        self.assertLessEqual(bands["lower_long"]["cluster_high"], 59_900.0)

    def test_precursor_and_flush_quality_labels(self) -> None:
        now = 1_700_000_000.0
        db = db_mod.Database(str(Path(self.tmp.name) / "pre.db"))
        try:
            # warm-up liquidations in the 10m precursor window
            rows = [
                (now - 500, "BTCUSDT", "USDT", "LONG", 60_200.0, 2.0, 120_000.0, "binance"),
                (now - 400, "BTCUSDT", "USDT", "LONG", 60_150.0, 3.0, 180_000.0, "binance"),
                (now - 300, "BTCUSDT", "USDT", "LONG", 60_100.0, 4.0, 240_000.0, "bybit"),
            ]
            db.insert_liquidations(rows)

            st = col.MarketState()
            st.record_oi_snapshot(now - 900, 80_000.0, 20_000.0, 30_000.0)
            st.record_oi_snapshot(now - 60, 80_400.0, 20_100.0, 30_100.0)  # rising into trigger
            with st._lock:
                st.usdt_basis_pct = -0.05
                st.coinbase_premium_pct = -0.04
            cur_min = int(now // 60)
            for m in range(cur_min - 9, cur_min + 1):
                st.klines.upsert(
                    "SPOT",
                    col.Bar1m(m, 60500, 60550, 60100, 60200, 1_500_000.0, 500_000.0, -500_000.0),
                )
                st.klines.upsert(
                    "USDT",
                    col.Bar1m(m, 60500, 60550, 60050, 60150, 3_000_000.0, 900_000.0, -1_200_000.0),
                )

            pre = az.evaluate_precursor(st, db, self.cfg, now_ts=now, event_started_at=now)
            self.assertGreaterEqual(pre["score"], 0.20)
            self.assertIn(pre["label"], ("中等铺垫", "强铺垫", "偏弱铺垫"))

            open_snap = {
                "oi_change_pct": 0.12,
                "trend_warning": True,
                "spot_dump_warning": True,
                "spot_delta_5m": -2_000_000.0,
                "perp_delta_5m": -8_000_000.0,
            }
            # turned: open +OI -> close -OI without spot lead
            close_turned = {
                "dominant_side": "LONG",
                "oi_change_pct": -0.20,
                "trend_warning": False,
                "spot_dump_warning": False,
                "spot_delta_5m": 200_000.0,
                "perp_delta_5m": -1_000_000.0,
                "spot_bars_5m": 4,
            }
            fq1 = az.evaluate_flush_quality(open_snap, close_turned)
            self.assertEqual(fq1["tag"], "turned_flush")

            close_fake = {
                "dominant_side": "LONG",
                "oi_change_pct": 0.10,
                "trend_warning": True,
                "spot_dump_warning": True,
                "spot_delta_5m": -2_500_000.0,
                "perp_delta_5m": -9_000_000.0,
            }
            fq2 = az.evaluate_flush_quality(open_snap, close_fake)
            self.assertEqual(fq2["tag"], "fake_flush")

            close_true = {
                "dominant_side": "LONG",
                "oi_change_pct": -0.40,
                "trend_warning": False,
                "spot_dump_warning": False,
                "spot_delta_5m": 500_000.0,
                "perp_delta_5m": -2_000_000.0,
                "spot_bars_5m": 4,
            }
            fq3 = az.evaluate_flush_quality({"oi_change_pct": -0.10, "trend_warning": False}, close_true)
            self.assertEqual(fq3["tag"], "true_flush")

            close_contested = {
                "dominant_side": "LONG", "oi_change_pct": -0.20, "trend_warning": False,
                "spot_dump_warning": True, "spot_delta_5m": -2_000_000.0, "spot_bars_5m": 4,
            }
            fq4 = az.evaluate_flush_quality({"oi_change_pct": 0.20, "trend_warning": True}, close_contested)
            self.assertEqual(fq4["tag"], "contested_flush")
            self.assertIn("现货仍顺势", fq4["badge"])
        finally:
            db.close()


class TestEventEvidenceAndRetest(unittest.TestCase):
    def test_precursor_excludes_late_state_and_incomplete_bars(self) -> None:
        t = 1_700_000_040.0  # on a minute boundary
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "test.db"))
            state = col.MarketState()
            state.record_oi_snapshot(t - 600, 1_000, None, None, oi_bybit_usdt=300)
            state.record_oi_snapshot(t - 60, 1_004, None, None, oi_okx_usdt=500)
            state.record_oi_snapshot(t + 10, 500, None, None, oi_bybit_usdt=300)
            state.record_quotes(t - 30, {"usdt_basis_pct": -0.02, "usdt_funding_pct": 0.025})
            state.record_quotes(t + 5, {"usdt_basis_pct": 0.30})
            for idx in range(int(t // 60) - 9, int(t // 60)):
                state.klines.upsert("USDT", col.Bar1m(
                    idx, 60_000, 60_000, 59_600, 59_700, 10, 0, -10,
                    received_at=(idx + 1) * 60 + 0.05,
                ))
            state.klines.upsert("SPOT", col.Bar1m(
                int(t // 60) - 2, 60_000, 60_000, 59_000, 59_000, 1e8, 0, -1e8, closed=False,
            ))
            with_database = db_mod.Database(cfg["storage"]["path"])
            try:
                with_database.insert_liquidations([
                    (t - 20, "BTCUSDT", "USDT", "LONG", 60_000, 1, 60_000, "binance", t - 19),
                    (t - 10, "BTCUSDT", "USDT", "LONG", 59_999, 1, 59_999, "binance", t + 1),
                    (t, "BTCUSDT", "USDT", "LONG", 59_998, 1, 59_998, "binance", t),
                ])
                pre = az.evaluate_precursor(
                    state, with_database, cfg, now_ts=t + 20, event_started_at=t,
                    markets=[{"exchange": venue, "symbol": "BTCUSDT"} for venue in ("binance", "bybit")],
                )
                self.assertAlmostEqual(pre["oi_change_pct"], 0.4)
                self.assertEqual(len(pre["oi_evidence"]["markets"]), 1)
                self.assertEqual(pre["basis_pct"], -0.02)
                self.assertEqual(pre["pre_liq_usd"], 60_000)
                self.assertIsNone(pre["spot_delta_usd"])
                self.assertEqual(pre["perp_delta_usd"], -80)
                self.assertEqual(pre["strongest"]["exchange"], "binance")
                self.assertIsNone(pre["candidates"][1]["score"])
                self.assertIsNone(state.compare_contract_oi(t - 600, t + 201)["change_pct"])
            finally:
                with_database.close()

    def test_stale_liquidations_stay_in_raw_storage_and_out_of_events(self) -> None:
        now = 1_700_000_040.0
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "test.db"))
            cfg["schedule"]["sleep_window"] = "off"
            db = db_mod.Database(cfg["storage"]["path"])
            state = col.MarketState()
            det = az.BtcPulseDetector(cfg, db, state)

            for group in az.liquidation_feeds(cfg).values():
                for feed in group:
                    state.feed_health.ready(feed, now - 61)

            def send(ts, arrival, exchange="binance", usd=100_000, price=61_449):
                det.on_liq(col.Liq(ts, arrival, "BTCUSDT", "USDT", "SHORT", price, 1, usd, exchange))

            try:
                for n in range(7, 0, -1):
                    send(now - n, now - n)
                send(now - 25_179, now, "okx", price=60_520)
                send(now + 6, now, "okx")
                send(0, now, "okx")
                det.tick(now)
                self.assertIsNone(det.event)
                self.assertEqual(det.window.active_seconds, 7)
                self.assertEqual(det.baseline.sum, 700_000)
                self.assertEqual(sum(det.rejected_liqs.values()), 3)

                send(now, now + 1)
                det.tick(now + 1)
                event = det.event
                self.assertIsNotNone(event)
                self.assertEqual(event.trigger_reason, "density")
                self.assertIsNone(event.analysis["precursor"]["score"])
                anchor = now - 7
                self.assertEqual(event.oi_anchor_at, anchor)
                self.assertIn("前兆", tg.msg_event_open(event, 60))
                self.assertIn("不可评估", tg.msg_event_open(event, 60))
                send(now - 12, now + 2, "bybit")
                send(now - 60_117, now + 3, "okx", price=58_454)
                det.tick(now + 26)
                det.tick(now + 87)
                self.assertIsNone(det.event)
                self.assertEqual(event.oi_anchor_at, anchor)
                self.assertLess(event.analysis["magnets"]["end_ts"], anchor)
                self.assertEqual(event.analysis["precursor"]["end_ts"], anchor)
                self.assertEqual(event.total, 900_000)
                self.assertEqual(event.cluster["price_low"], 61_449)
                self.assertEqual(len(db.get_timeline(event.id)), 9)
                self.assertTrue(all(row["arrival"] is not None for row in db.get_timeline(event.id)))
                self.assertEqual(len(db.get_liquidations_range(0, now + 6)), 13)
                close_card = tg._plain(tg.msg_event_close(event, "closed"))
                self.assertIn("触发至收口 86s", close_card)
                self.assertIn("较触发增加 $100.0K", close_card)
                self.assertIn("视窗峰值", close_card)
            finally:
                db.close()

    def test_live_clock_boundary_and_historical_as_of(self) -> None:
        self.assertIsNone(col.liquidation_time_issue(1000, 1060, 60))
        self.assertEqual(col.liquidation_time_issue(1000, 1061, 60), "stale_event_time")
        self.assertIsNone(col.liquidation_time_issue(1005, 1000, 60))
        self.assertEqual(col.liquidation_time_issue(1005.001, 1000, 60), "future_event_time")
        db = db_mod.Database(":memory:")
        self.addCleanup(db.close)
        db.insert_liquidations([
            (ts, "BTC-USDT-SWAP", "USDT", "LONG", 60000, 1, 60000, "okx", arrival)
            for ts, arrival in ((1000, 1061), (1001, 1101), (1050, 1000), (1004, 1000), (1002, None), (0, 1000))
        ])
        rows = az._historical_liquidations(db, {}, 0, 1100)
        self.assertEqual([r["ts"] for r in rows], [1000, 1002, 1004])
        pre = az.evaluate_precursor(col.MarketState(), db, {}, now_ts=1100)
        self.assertEqual(pre["pre_liq_usd"], 120000)
        det = az.BtcPulseDetector(_make_cfg(db.path), db, col.MarketState())
        det.on_liq(col.Liq(1004, 1000, "BTCUSDT", "USDT", "LONG", 60000, 1, 60000))
        det.on_liq(col.Liq(1006, 1000, "BTCUSDT", "USDT", "LONG", 60000, 1, 60000))
        self.assertEqual(det.window.total, 60000)
        self.assertEqual(det.rejected_liqs[("binance", "future_event_time")], 1)
        self.assertEqual(len(det.pending_liqs), 2)

    def test_rolling_window_expires_out_of_order_events_and_caps_clock_skew(self) -> None:
        window = az.BtcRollingWindow(60)
        for ts, arrival in ((100, 100), (90, 101), (104, 102), (103, 103)):
            window.add(col.Liq(ts, arrival, "BTCUSDT", "USDT", "SHORT", 61_000, 1, 100))
        self.assertEqual(set(window.second_counts), {90, 100, 102, 103})
        window.expire(151)
        self.assertEqual(set(window.second_counts), {100, 102, 103})
        self.assertEqual(window.total, 300)

    def test_close_flow_and_retest_labels_use_the_liquidated_side(self) -> None:
        for side, amount, label in (("LONG", -75_210_000, "卖"), ("SHORT", 75_210_000, "买")):
            flush = az.evaluate_flush_quality({"oi_change_pct": 0.01}, {
                "dominant_side": side, "oi_change_pct": 0.08, "perp_delta_5m": amount,
            })
            self.assertIn(f"{label}盘仍在推进", flush["badge"])
            self.assertIn(f"净{label} $75.21M", flush["note"])
        self.assertEqual(az.event_retest_label({"status": "held", "side": "SHORT"}), "反抽受阻")
        self.assertEqual(az.event_retest_label({"status": "held", "side": "LONG"}), "回踩守住")

    def test_event_retest_survives_restart_and_notifies_once(self) -> None:
        t = 1_700_000_040.0
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "test.db"))
            cfg["schedule"]["sleep_window"] = "off"
            db = db_mod.Database(cfg["storage"]["path"])
            state = col.MarketState()
            messages = []

            class Notifier:
                send = staticmethod(messages.append)

            try:
                det = az.BtcPulseDetector(cfg, db, state, notifier=Notifier())
                det.on_liq(col.Liq(t, t + 1, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
                det.on_liq(col.Liq(t, t + 1.2, "BTCUSDT", "USDT", "LONG", 60_010, 1, 60_000))
                det.on_liq(col.Liq(t - 1, t + 2, "BTCUSDT", "USDT", "LONG", 59_950, 1, 59_950, "bybit"))
                det.tick(t + 3)
                ev = det.event
                self.assertEqual(ev.started_at, t - 1)
                self.assertEqual(ev.last_ts, t)
                self.assertEqual(ev.analysis["spread"][0]["exchange"], "bybit")
                original_open = ev.open_snapshot.copy()
                det.tick(t + 88)
                self.assertIsNone(det.event)
                self.assertEqual(ev.analysis["open_snapshot"], original_open)
                self.assertEqual(ev.analysis["event_times"]["close_ts"], t + 88)
                self.assertEqual(ev.analysis["retest"]["status"], "pending")
                start = int(ev.analysis["retest"]["start_ts"])
                original_deadline = start + 10 * 60
                self.assertIn("计划观察至 " + tg._bj_time(original_deadline), tg._plain(messages[-1]))
                self.assertNotIn("前兆", messages[-1])
                for card in (messages[0], messages[-1]):
                    plain = tg._plain(card)
                    for removed in ("秒出现强平", "分市场", "交易所事件时间顺序", "VPS 接收时间顺序",
                                    "标记−指数", "永续−现货", "触发时相对各所基线"):
                        self.assertNotIn(removed, plain)
                reply = tg.handle_telegram_command(det, "/set retest 15", "123", now=t + 90)
                self.assertIn("15m", reply)
                self.assertEqual(ev.analysis["retest"]["deadline_ts"], original_deadline)
                db.close()
                db = db_mod.Database(cfg["storage"]["path"])
                fresh_cfg = _make_cfg(db.path)
                fresh_cfg["schedule"]["sleep_window"] = "off"
                det = az.BtcPulseDetector(fresh_cfg, db, state, notifier=Notifier())
                self.assertIn("retest_minutes", det.load_persisted_params())
                self.assertEqual(det.get_params()["retest_minutes"], 15)
                idx = start // 60
                state.klines.upsert("USDT", col.Bar1m(idx, 60_010, 60_100, 60_005, 60_070, 0, 0, 0))
                state.klines.upsert("USDT", col.Bar1m(idx + 1, 60_070, 60_080, 60_000, 60_030, 0, 0, 0))
                det.tick(start + 121)
                det.tick(start + 130)
                saved = json.loads(db.find_events(ev.id)[0]["analysis_json"])
                self.assertEqual(saved["retest"]["status"], "held")
                self.assertEqual(saved["retest"]["deadline_ts"], original_deadline)
                self.assertEqual(len(saved["retest"]["bars"]), 2)
                self.assertEqual(sum("回踩守住" in message for message in messages), 1)
                self.assertIn(tg._bj_time(t + 3), tg._plain(messages[-1]))
                self.assertIn(tg._bj_time(saved["retest"]["result_ts"]), tg._plain(messages[-1]))
                self.assertIn("Binance BTCUSDT 本事件多单强平带", messages[-1])
                self.assertIn("结果分钟：低点 $60,000 · 收盘 $60,030", tg._plain(messages[-1]))
                self.assertEqual(db.pending_retests(), [])
                db.upsert_metrics_bulk({
                    "minute_ts": start + i * 60, "usdt_low": 59_940, "usdt_high": 60_100,
                } for i in range(5))
                output = io.StringIO()
                with mock.patch("sys.stdout", output):
                    bt._print_post_close_outcomes(db, {**saved["retest"], "reference_close": 60_000})
                self.assertIn("越过密集带远边 · 最大逆向波动 0.10%", output.getvalue())
                self.assertIn("15m  样本 5/15", output.getvalue())
            finally:
                db.close()

    def test_event_notice_receipt_is_status_visible_and_unknown_is_not_resent(self) -> None:
        t = 1_700_000_040.0
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "notice.db"))
            cfg["schedule"]["sleep_window"] = "off"
            db = db_mod.Database(cfg["storage"]["path"])
            state = col.MarketState()

            class Notifier:
                def __init__(self) -> None:
                    self.pending = []

                def send(self, text: str):
                    fut = tg.Future()
                    self.pending.append(fut)
                    return fut

            notifier = Notifier()
            try:
                det = az.BtcPulseDetector(cfg, db, state, notifier=notifier)
                det.on_liq(col.Liq(t, t, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
                det.tick(t)
                self.assertEqual(len(notifier.pending), 1)
                self.assertTrue(db.get_settings()["event.delivery.latest"].endswith("open sending"))
                notifier.pending[0].set_result("sent")
                latest = db.get_settings()["event.delivery.latest"]
                self.assertTrue(latest.endswith("open sent"))
                status = tg.msg_status(det, state, now=t)
                self.assertIn("最近事件通知", status)
                self.assertIn("开仓", status)
                self.assertIn("已确认发送", status)

                det.tick(t + 90)
                self.assertIsNone(det.event)
                self.assertEqual(len(notifier.pending), 2)
                notifier.pending[1].set_result("unknown")
                self.assertTrue(db.get_settings()["event.delivery.latest"].endswith("close unknown"))
                det.tick(t + 150)
                self.assertEqual(len(notifier.pending), 2)

                db.begin_event_notice("older", "open")
                db.begin_event_notice("newer", "retest")
                db.finish_event_notice("older", "open", "sent")
                self.assertTrue(db.get_settings()["event.delivery.latest"].endswith("retest sending"))
                db.recover_event_notices()
                self.assertEqual(db.get_settings()["event.delivery.latest"], "newer retest unknown")
                db.finish_event_notice("newer", "retest", "sent")
                self.assertEqual(db.get_settings()["event.delivery.latest"], "newer retest unknown")
            finally:
                db.close()

    def test_retest_timeout_break_and_gap(self) -> None:
        start = 1_700_000_040
        spec = {"status": "pending", "start_ts": start, "deadline_ts": start + 120,
                "side": "SHORT", "cluster_low": 60_000, "cluster_high": 60_020, "extreme": 60_040}
        state = col.MarketState()
        idx = start // 60
        state.klines.upsert("USDT", col.Bar1m(idx + 1, 60_030, 60_080, 60_000, 60_030, 0, 0, 0))
        self.assertIsNone(az.evaluate_retest(spec, state, start + 120))
        self.assertIsNone(az.evaluate_retest(spec, state, start + 135))
        state.klines.upsert("USDT", col.Bar1m(idx, 60_000, 60_030, 59_980, 60_000, 0, 0, 0))
        self.assertEqual(az.evaluate_retest(spec, state, start + 180)["status"], "invalidated")
        state.klines.upsert("USDT", col.Bar1m(idx + 1, 60_000, 60_030, 59_980, 60_000, 0, 0, 0))
        self.assertEqual(az.evaluate_retest(spec, state, start + 120)["status"], "expired")

    def test_close_oi_alignment_and_retest_band(self) -> None:
        market = {
            "exchange": "binance", "symbol": "BTCUSDT", "unit": "BTC",
            "start_received_at": 10.0, "start_btc": 100.0, "end_received_at": 20.0,
        }
        opened = {"oi_change_pct": 0.2, "oi_evidence": {"markets": [{**market, "end_btc": 110.0}]}}
        drifted = {"oi_evidence": {"markets": [{**market, "start_received_at": 11.0, "end_btc": 90.0}]},
                   "oi_change_pct": -1.0, "dims": {"oi": 35, "flow_basis": 0, "liq_quality": 0, "crowding": 0}}
        flush_open, updates = az._align_close_oi(opened, drifted)
        self.assertEqual(updates["oi_basis"], "unaligned")
        self.assertEqual(flush_open["oi_change_pct"], 0.2)
        unaligned = az.evaluate_flush_quality(flush_open, {**drifted, **updates})
        self.assertEqual(unaligned["tag"], "unaligned")
        self.assertIn("合约样本不一致", unaligned["note"])
        _, empty_basis = az._align_close_oi({"oi_evidence": {"markets": []}}, {"oi_evidence": {"markets": []}})
        self.assertEqual(empty_basis["oi_basis"], "close_only")

        matched = {"oi_evidence": {"markets": [{**market, "end_btc": 90.0}]}, "oi_change_pct": -5.0,
                   "dominant_side": "LONG", "spot_dump_warning": False, "spot_flow_warning": False,
                   "cb_dump_warning": False, "spot_bars_5m": 4, "spot_delta_5m": 100.0,
                   "dims": {"oi": 0, "flow_basis": 0, "liq_quality": 0, "crowding": 0}}
        flush_open, updates = az._align_close_oi(opened, matched)
        self.assertEqual(updates["oi_basis"], "aligned")
        self.assertAlmostEqual(flush_open["oi_change_pct"], 10.0)
        self.assertAlmostEqual(updates["oi_change_pct"], -10.0)
        matched.update(updates)
        az._apply_aligned_oi_score(matched, _make_cfg(":memory:"))
        self.assertEqual(matched["oi_change_pct"], updates["oi_change_pct"])

        t = 1_700_000_040.0
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "band.db"))
            cfg["schedule"]["sleep_window"] = "off"
            db = db_mod.Database(cfg["storage"]["path"])
            state = col.MarketState()
            messages = []
            try:
                det = az.BtcPulseDetector(cfg, db, state, notifier=mock.Mock(send=messages.append),
                                          collector=col.MarketCollector(cfg, state))
                det.on_liq(col.Liq(t, t, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
                det.tick(t)
                lone = det.event
                det.tick(t + 90)
                self.assertEqual(lone.analysis["retest"], {"status": "unavailable", "reason": "同侧价位样本不足"})
                self.assertIn("同侧价位样本不足", tg._plain(messages[-1]))

                det.on_liq(col.Liq(t + 200, t + 200, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
                det.on_liq(col.Liq(t + 201, t + 201, "BTCUSDT", "USDT", "LONG", 59_000, 1, 10_000))
                det.tick(t + 202)
                event = det.event
                det.tick(t + 290)
                band = event.analysis["retest"]
                self.assertEqual(band["status"], "pending")
                self.assertEqual(band["extreme"], band["cluster_low"])
                self.assertGreater(band["extreme"], 59_000)
                self.assertIsNone(det._retest_gap_due(band, band["start_ts"] + 30))
                self.assertEqual(det._retest_gap_due(band, band["start_ts"] + 75), band["start_ts"] + 75)
                with mock.patch.object(det.collector.fapi, "get", return_value=[]):
                    prepared = det._prepare_retest_recovery(event.id, band["deadline_ts"] + 15 * 60 + 1)
                    det._apply_retest_recovery(event.id, prepared, band["deadline_ts"] + 15 * 60 + 1)
                saved = json.loads(db.find_events(event.id)[0]["analysis_json"])["retest"]
                self.assertEqual(saved["status"], "insufficient")
                self.assertIn("分钟行情缺样，无法判定", tg._plain(messages[-1]))
            finally:
                db.close()


class TestMarketDataQuality(unittest.TestCase):
    def test_fast_poll_empty_and_malformed_legs_at_collector_entry(self):
        state = col.MarketState()
        collector = col.MarketCollector(_make_cfg(":memory:"), state)
        def initial(endpoint, params):
            if endpoint.endswith("openInterest"):
                return {"openInterest": 50}
            if endpoint.endswith("open-interest"):
                return {"data": [{"instId": "ETH-USDT-SWAP", "oiCcy": "9999"},
                                 {"instId": "BTC-USDT-SWAP", "oiCcy": "20"}]}
            return {}
        with mock.patch.object(col.ExchangeREST, "get", side_effect=initial), mock.patch.object(col.time, "time", return_value=1000):
            self.assertTrue(collector.poll_fast())
        self.assertEqual(state.oi_view(1000)["total"], 120)
        with mock.patch.object(col.ExchangeREST, "get", side_effect=OSError("offline")), mock.patch.object(col.time, "time", return_value=1060):
            self.assertFalse(collector.poll_fast())
        with mock.patch.object(col.ExchangeREST, "get", return_value={}), mock.patch.object(col.time, "time", return_value=1070):
            self.assertFalse(collector.poll_fast())
        self.assertEqual(state.last_oi_ts, 1000)
        self.assertEqual(state.oi_view(1180)["total"], 120)
        self.assertIsNone(state.oi_view(1181)["total"])

    def test_partial_oi_percentile_uses_identical_historical_legs(self):
        state = col.MarketState()
        now = 1700000040
        for i in range(1, 15):
            state.record_oi_snapshot(now - i * 3600, i, 9000, 1000)
        state.record_oi_snapshot(now, 20, None, None)
        self.assertEqual(state.oi_7d_percentile(now_ts=now), 100)
        self.assertIsNone(state.oi_7d_percentile(now_ts=now+181))

    def test_coverage_excludes_disconnected_minutes_but_counts_connected_quiet(self):
        db = db_mod.Database(":memory:")
        self.addCleanup(db.close)
        state = col.MarketState()
        cfg = _make_cfg(":memory:")
        cfg["source"].update(okx_enabled=False, bybit_enabled=False)
        det = az.BtcPulseDetector(cfg, db, state)
        det.baseline.start_idx = 100
        det.min_base_min = 1
        for feed in ("fstream", "dstream"):
            state.feed_health.ready(feed, 6000)
        det.baseline.add(6001, 100)
        state.feed_health.down("dstream", 6125)
        state.feed_health.ready("dstream", 6175)
        det.baseline.add(6140, 1000)
        healthy, avg = det.baseline_evidence(6300)
        self.assertFalse(healthy)  # 3 / 4 complete historical minutes
        self.assertAlmostEqual(avg, 100 / 3)
        det.window.total = det.min_total * 0.6
        det.window.second_counts = dict.fromkeys(range(det.min_active_s), 1)
        self.assertIsNone(det._should_trigger(6300))
        det.window.total = det.min_total
        self.assertEqual(det._should_trigger(6300), "notional")

    def test_field_freshness_and_partial_poll_do_not_refresh_other_fields(self):
        state = col.MarketState()
        state.record_field("global_ls_usdt", 2.5, 1000, 1010)
        state.record_quotes(1020, {"usdt_basis_pct": 0.2, "usdt_funding_pct": 0.03})
        state.record_quotes(1190, {"usdt_funding_pct": 0})
        row = state.to_metric_row(1200, 1201)
        self.assertIsNone(row["usdt_basis_pct"])
        self.assertEqual(row["usdt_funding_pct"], 0)
        self.assertEqual(row["global_ls_usdt"], 2.5)
        self.assertNotIn("global_ls_usdt", state.quotes_at(1601))
        state.record_field("global_ls_usdt", float("nan"), 1601, 1601)
        self.assertNotIn("global_ls_usdt", state.quotes_at(1601))

    def test_okx_batch_isolates_bad_details_and_keeps_ambiguous_repeats(self):
        good = {"bkPx": "60000", "sz": "25", "posSide": "long", "side": "sell", "ts": "1000000"}
        issues = col.Counter()
        details = [good, {**good, "sz": "bad"}, {**good, "bkPx": "nan"},
                   {**good, "side": "buy"}, {**good, "sz": "1e308", "bkPx": "1e308"}, good]
        msg = {"arg": {"channel": "liquidation-orders"}, "data": [{"instId": "BTC-USDT-SWAP", "details": details}]}
        result = col.parse_okx_liquidations(msg, issues)
        self.assertEqual([x.notional_usd for x in result], [15000, 15000])
        self.assertEqual(issues, {"invalid_price_or_size": 2, "conflicting_side": 1, "invalid_conversion": 1})

    def test_partial_oi_and_empty_poll_preserve_real_observation_times(self) -> None:
        s = col.MarketState()
        s.record_oi_snapshot(1000, 10, 20, 30)
        s.record_oi_snapshot(1060, 15, None, None)
        s.record_oi_snapshot(1070, None, None, None)
        self.assertEqual(s.oi_binance_btc, 65)
        self.assertEqual(s.last_oi_ts, 1060)
        delta = s.compare_contract_oi(1000, 1070)
        self.assertAlmostEqual(delta["change_btc"], 5)
        self.assertEqual(len(delta["markets"]), 1)
        self.assertIsNone(s.compare_contract_oi(1060, 1070)["change_pct"])
        self.assertEqual(s.oi_view(1180)["total"], 65)
        self.assertEqual(s.oi_view(1181)["total"], 15)
        s.record_oi_snapshot(1190, 0, None, None)
        self.assertEqual(s.oi_binance_btc, 0)
        self.assertIsNone(s.oi_view(1371)["total"])

    def test_native_inverse_oi_ignores_price_revaluation(self) -> None:
        state = col.MarketState()
        inverse = ("binance", "BTCUSD_PERP")
        linear = ("binance", "BTCUSDT")
        t = 1_700_000_040.0
        state.record_oi_snapshot(t, 100, None, 100, native={
            inverse: col.ContractOI(60_000, "contracts", 100),
            linear: col.ContractOI(100, "BTC", 100),
        })
        state.record_oi_snapshot(t + 60, 102, None, 120, native={
            inverse: col.ContractOI(60_000, "contracts", 120),
            linear: col.ContractOI(102, "BTC", 102),
        })
        delta = state.compare_contract_oi(t, t + 60)
        self.assertAlmostEqual(delta["change_pct"], 1)
        self.assertEqual(delta["markets"][1]["change_pct"], 0)
        self.assertEqual(delta["markets"][1]["end_btc"], 100)
        self.assertEqual(col._bybit_single_oi({"openInterest": "200"}), 100)

    def test_coinbase_premium_uses_fresh_spot_trades_at_face_value(self) -> None:
        t = 1_700_000_040.0
        state = col.MarketState()
        collector = col.MarketCollector(_make_cfg(":memory:"), state)
        state.klines.upsert("USDT", col.Bar1m(int(t // 60), 60_000, 60_100, 59_990, 60_060, 0, 0, 0,
                                             received_at=t - 1))
        data = {
            "cb_tk": {"price": "59880", "time": "2023-11-14T22:13:59Z",
                      "bid": "60298", "ask": "60302"},
            "cb_usdt": {"bid": "0.9979", "ask": "0.9981"},
            "bn_spot_trade": [{"price": "60000", "time": int(t * 1000)}],
            "bn_spot_book": {"bidPrice": "59999", "askPrice": "60001"},
        }
        timings = {key: (t - 1, t) for key in data}
        quotes = collector._spot_quotes(data, timings, t)
        self.assertAlmostEqual(quotes["coinbase_premium_pct"], -0.2)
        self.assertEqual(quotes["cb_premium_basis"], col.CB_PREMIUM_BASIS)
        self.assertAlmostEqual(quotes["perp_spot_basis_pct"], 0.1)
        data["bn_spot_trade"][0]["time"] = int((t - 7) * 1000)
        stale = collector._spot_quotes(data, timings, t)
        self.assertIsNone(stale["coinbase_premium_pct"])
        self.assertAlmostEqual(stale["perp_spot_basis_pct"], 0.1)
        data["bn_spot_trade"][0]["time"] = int(t * 1000)
        del data["cb_usdt"]
        self.assertAlmostEqual(collector._spot_quotes(data, timings, t)["coinbase_premium_pct"], -0.2)
        del data["cb_tk"]["time"]
        self.assertIsNone(collector._spot_quotes(data, timings, t)["coinbase_premium_pct"])
        self.assertIsNone(state.cb_premium_avg(4, t - 10))

    def test_cb_report_keeps_legacy_premium_out_of_coinglass_series(self) -> None:
        t = 1_700_000_040
        db = db_mod.Database(":memory:")
        try:
            db.upsert_metric_1m({"minute_ts": t - 120, "coinbase_premium_usd_pct": 0.25})
            db.upsert_metric_1m({"minute_ts": t - 60, "coinbase_premium_cg_pct": -0.2})
            report = az._aggregate_window_metrics(col.MarketState(), db, t - 180, t)
            self.assertAlmostEqual(report["cb_prem_avg"], -0.2)
        finally:
            db.close()

    def test_disconnection_marks_coverage_and_trade_id_gap_is_not_zero_flow(self) -> None:
        state = col.MarketState()
        health = state.feed_health
        db = db_mod.Database(":memory:")
        try:
            health.ready("okx", 100)
            health.seen("okx", 110, 109.5, liquidation=True)
            health.checkpoint(db, 120)
            health.down("okx", 125)
            health.ready("okx", 135)
            health.checkpoint(db, 150)
            self.assertAlmostEqual(db.feed_coverage(100, 150)["okx"], 0.8)
            self.assertEqual(health.snapshot()["okx"]["last_liquidation_at"], 110)
        finally:
            db.close()
        tape = state.trade_tapes["SPOT"]
        for trade_id, second, maker_buy in ((1, 100, True), (2, 101, False), (3, 105, True)):
            message = {"e": "aggTrade", "a": trade_id, "s": "BTCUSDT", "T": second * 1000,
                       "p": "60000", "q": "1", "m": maker_buy}
            col.handle_ws_message(json.dumps(message), "SPOT", state, self.fail, name="trade_spot")
        complete = tape.window(100, 105)
        self.assertTrue(complete["complete"])
        self.assertEqual(complete["buy_usdt"], 60_000)
        self.assertEqual(complete["sell_usdt"], 60_000)
        tape.add({"a": 5, "s": "BTCUSDT", "T": 106_000, "p": "60000", "q": "1", "m": False})
        self.assertEqual(tape.window(101, 106), {"start_ts": 101, "end_ts": 106, "complete": False})

    def test_trade_flow_is_saved_for_trigger_close_and_followup(self) -> None:
        t = 1_700_000_040
        state = col.MarketState()
        db = db_mod.Database(":memory:")
        try:
            cfg = _make_cfg(":memory:")
            cfg["schedule"]["sleep_window"] = "off"
            det = az.BtcPulseDetector(cfg, db, state)
            next_id = 0

            def collect(start: int, stop: int) -> None:
                nonlocal next_id
                for second in range(start, stop):
                    next_id += 1
                    frame = {"a": next_id, "s": "BTCUSDT", "T": second * 1000,
                             "p": 60_000 + next_id, "q": "0.1", "m": False}
                    self.assertIsNotNone(state.trade_tapes["SPOT"].add(frame))
                    self.assertIsNotNone(state.trade_tapes["USDT"].add({**frame, "m": True}))

            collect(t - 62, t + 1)
            det.on_liq(col.Liq(t, t, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
            det.tick(t)
            event_id = det.event.id
            close = t + 90
            collect(t + 1, close + 1)
            det.tick(close)
            self.assertIsNone(det.event)
            self.assertEqual(len(db.trade_flows()), 1)
            # The pending window survives restoration from the database.
            det = az.BtcPulseDetector(cfg, db, state)
            collect(close + 1, close + 66)
            det.tick(close + 65)
            rows = db.trade_flows(event_id)
            self.assertEqual([r["phase"] for r in rows], ["trigger", "close", "after"])
            after = json.loads(rows[-1]["summary_json"])
            self.assertTrue(after["SPOT"]["60"]["complete"])
            self.assertGreater(after["SPOT"]["5"]["net_usdt"], 0)
            self.assertLess(after["USDT"]["15"]["net_usdt"], 0)
            self.assertEqual(db.trade_flows(), [])
        finally:
            db.close()


class TestBedtimeAndMorningReports(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "rep.db")
        self.db = db_mod.Database(self.db_path)
        self.cfg = _make_cfg(self.db_path)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_reports_mark_missing_market_data(self) -> None:
        now = _ts_utc8(2026, 11, 25, 7)
        state = col.MarketState()
        bedtime = az.build_bedtime_checkup(state, self.db, self.cfg, now_ts=now)
        morning = az.build_morning_report(state, self.db, self.cfg, now_ts=now)
        self.assertEqual(bedtime["risk_level"], "insufficient")
        self.assertEqual(morning["regime"], "insufficient")
        self.assertEqual(bedtime["spot_coverage"], 0.0)
        self.assertIn("分钟样本覆盖", tg.msg_morning_report(morning))

    def test_bedtime_checkup_high_tree_risk(self) -> None:
        now = _ts_utc8(2026, 11, 25, 1, 0)
        st = col.MarketState()
        cur_hr = int(now // 3600)
        # Seed 168h OI ranging 100k..125k, then jump to 132k (99th percentile)
        pts = [(cur_hr - i, 60_000.0 + (i % 10) * 1500.0, 15_000.0, 25_000.0) for i in range(168, 1, -1)]
        with mock.patch.object(col.time, "time", return_value=now):
            st.seed_oi_hourly(pts)
        st.record_oi_snapshot(now - 4 * 3600, 77_000.0, 19_000.0, 28_000.0)  # 124k
        st.record_oi_snapshot(now, 83_000.0, 20_000.0, 29_000.0)             # 132k (+6.45% in 4h)
        with st._lock:
            st.global_ls_usdt = 2.8
            st.top_ls_usdt = 1.4
            st.usdt_funding_pct = 0.032
            st.usdt_basis_pct = 0.09
            for key in ("global_ls_usdt", "top_ls_usdt", "usdt_basis_pct", "usdt_funding_pct"):
                st.record_field(key, getattr(st, key), now, now)

        cur_min = int(now // 60)
        for m in range(cur_min - 239, cur_min + 1):
            st.klines.upsert("SPOT", col.Bar1m(m, 62000, 62050, 61950, 62010, 1_000_000.0, 440_000.0, -120_000.0))
            st.klines.upsert("USDT", col.Bar1m(m, 62000, 62060, 61960, 62040, 2_000_000.0, 1_100_000.0, 200_000.0))

        rep = az.build_bedtime_checkup(st, self.db, self.cfg, now_ts=now)
        self.assertGreaterEqual(rep["fragility_score"], 68.0)
        self.assertEqual(rep["risk_level"], "high")
        self.assertIn("高危", rep["badge"])
        for idx in list(st.klines.bars["SPOT"])[::3]:
            del st.klines.bars["SPOT"][idx]
        partial = az.build_bedtime_checkup(st, self.db, self.cfg, now_ts=now)
        self.assertGreaterEqual(partial["fragility_score"], 65)
        self.assertEqual(partial["risk_level"], "insufficient")

    def test_report_price_and_band_use_their_respective_references(self) -> None:
        now = _ts_utc8(2026, 12, 2, 7)
        self.db.upsert_metrics_bulk([
            {"minute_ts": int(now - 120), "usdt_close": 60626},
            {"minute_ts": int(now - 60), "usdt_close": 59844},
        ])
        self.db.insert_liquidations([
            (now - 90, "BTCUSDT", "USDT", "LONG", 59850, 1, 59850),
            (now - 80, "BTCUSDT", "USDT", "LONG", 59992, 1, 59992),
        ])
        state = col.MarketState()
        with mock.patch.object(state, "current_price", return_value=59879):
            report = az.build_morning_report(state, self.db, self.cfg, now_ts=now)
        self.assertEqual(report["price_close"], 59844)
        self.assertAlmostEqual(report["price_change_pct"], (59844 / 60626 - 1) * 100)
        for reference, expected in ((59879, "在带内"), (59850, "在带内"), (59992, "在带内"),
                                    (60000, "在带上方"), (59800, "在带下方")):
            with self.subTest(reference=reference):
                card = tg._plain(tg.msg_morning_report({**report, "reference_price": reference}))
                self.assertIn("$60,626 → $59,844", card)
                self.assertIn("现价" + expected, card)

    def test_morning_report_regimes(self) -> None:
        now = _ts_utc8(2026, 11, 25, 7, 0)
        cur_min = int(now // 60)

        # 1) spot_trend (downtrend driven by spot selling, OI flat/up)
        st1 = col.MarketState()
        st1.record_oi_snapshot(now - 6 * 3600, 80_000.0, 20_000.0, 25_000.0)
        st1.record_oi_snapshot(now, 80_500.0, 20_100.0, 25_000.0)
        for i, m in enumerate(range(cur_min - 359, cur_min + 1)):
            p = 62000.0 - i * 3.0
            st1.klines.upsert("SPOT", col.Bar1m(m, p, p + 10, p - 10, p - 2, 1_000_000.0, 400_000.0, -200_000.0))
            st1.klines.upsert("USDT", col.Bar1m(m, p, p + 10, p - 10, p - 2, 2_000_000.0, 850_000.0, -300_000.0))
        rep1 = az.build_morning_report(st1, self.db, self.cfg, hours=6.0, now_ts=now)
        self.assertEqual(rep1["regime"], "spot_trend")

        # 2) perp_flush (large liquidations + OI dropped -1.2%, spot positive absorption)
        st2 = col.MarketState()
        st2.record_oi_snapshot(now - 6 * 3600, 80_000.0, 20_000.0, 25_000.0)
        st2.record_oi_snapshot(now, 78_800.0, 19_800.0, 24_900.0)
        for m in range(cur_min - 359, cur_min + 1):
            st2.klines.upsert("SPOT", col.Bar1m(m, 61000, 61100, 60800, 61050, 1_000_000.0, 530_000.0, 60_000.0))
            st2.klines.upsert("USDT", col.Bar1m(m, 61000, 61100, 60750, 61020, 2_000_000.0, 900_000.0, -200_000.0))
        self.db.insert_liquidations([
            (now - 3600, "BTCUSDT", "USDT", "LONG", 60300.0, 20.0, 1_206_000.0),
            (now - 3590, "BTCUSD_PERP", "COINM", "LONG", 60280.0, 10.0, 600_000.0),
        ])
        rep2 = az.build_morning_report(st2, self.db, self.cfg, hours=6.0, now_ts=now)
        self.assertEqual(rep2["regime"], "perp_flush")
        self.assertIsNotNone(rep2["long_cluster"]["cluster_low"])

        # 3) quiet_chop (empty liquidations, tiny amplitude)
        db_empty = db_mod.Database(str(Path(self.tmp.name) / "empty.db"))
        try:
            st3 = col.MarketState()
            st3.record_oi_snapshot(now - 6 * 3600, 80_000.0, 20_000.0, 25_000.0)
            st3.record_oi_snapshot(now, 80_050.0, 20_000.0, 25_000.0)
            for m in range(cur_min - 359, cur_min + 1):
                st3.klines.upsert("SPOT", col.Bar1m(m, 61000, 61100, 60950, 61020, 500_000.0, 250_000.0, 0.0))
                st3.klines.upsert("USDT", col.Bar1m(m, 61000, 61100, 60950, 61020, 800_000.0, 400_000.0, 0.0))
            rep3 = az.build_morning_report(st3, db_empty, self.cfg, hours=6.0, now_ts=now)
            self.assertEqual(rep3["regime"], "insufficient")
            self.assertEqual(rep3["feed_coverage"]["Binance"], 0)
            db_empty.save_feed_intervals(
                (source, now - 6 * 3600, now - 1)
                for source in ("fstream", "dstream", "bybit_lin", "bybit_inv", "okx")
            )
            rep3 = az.build_morning_report(st3, db_empty, self.cfg, hours=6.0, now_ts=now)
            self.assertEqual(rep3["regime"], "quiet_chop")
        finally:
            db_empty.close()


class TestScheduleSleepWindowAndDetector(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "det.db")
        self.db = db_mod.Database(self.db_path)
        self.cfg = _make_cfg(self.db_path)
        self.state = col.MarketState()
        self.det = az.BtcPulseDetector(self.cfg, self.db, self.state)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_sleep_window_normal_and_cross_midnight(self) -> None:
        self.assertTrue(cfg_mod.is_in_time_window(_ts_utc8(2026, 11, 25, 3, 0), "01:30-07:00", 8.0))
        self.assertFalse(cfg_mod.is_in_time_window(_ts_utc8(2026, 11, 25, 14, 0), "01:30-07:00", 8.0))
        self.assertTrue(cfg_mod.is_in_time_window(_ts_utc8(2026, 11, 25, 23, 45), "23:30-07:00", 8.0))
        self.assertTrue(cfg_mod.is_in_time_window(_ts_utc8(2026, 11, 25, 6, 59), "23:30-07:00", 8.0))
        self.assertFalse(cfg_mod.is_in_time_window(_ts_utc8(2026, 11, 25, 7, 0), "23:30-07:00", 8.0))

    def test_day_vs_night_threshold_and_pulse_density_trigger(self) -> None:
        t_day = _ts_utc8(2026, 11, 25, 14, 0)
        t_night = _ts_utc8(2026, 11, 25, 3, 0)

        self.det.on_liq(col.Liq(t_night, t_night, "BTCUSDT", "USDT", "LONG", 60000.0, 25.0, 1_500_000.0))
        self.det.tick(t_night)
        self.assertIsNotNone(self.det.event)
        self.det.tick(t_night + 120)
        self.assertIsNone(self.det.event)

        self.det.tick(t_day)
        self.assertEqual(self.det.window.total, 0.0)

        for group in az.liquidation_feeds(self.det.cfg).values():
            for feed in group:
                self.det.state.feed_health.ready(feed, t_day - 60)
        # Density trigger in daytime: 8 distinct seconds, total $800k (>= 0.5 * $1.5M)
        for i in range(8):
            ts = t_day + i + 0.2
            self.det.on_liq(col.Liq(ts, ts, "BTCUSDT", "USDT", "LONG", 60000.0, 1.67, 100_000.0))
        self.det.tick(t_day + 8.5)
        self.assertIsNotNone(self.det.event)
        self.assertEqual(self.det.event.trigger_reason, "density")

    def test_daily_scheduler_fires_once_per_date(self) -> None:
        sched = bt.DailyScheduler(self.db)
        t_0105 = _ts_utc8(2026, 11, 25, 1, 5)
        item = ("bedtime", "2026-11-25")
        self.assertEqual(sched.check_due(self.det, t_0105), [item])
        self.assertEqual(sched.check_due(self.det, t_0105 + 60), [item])
        self.assertTrue(self.db.claim_report(*item))
        self.assertFalse(self.db.claim_report(*item))
        self.assertEqual(sched.check_due(self.det, t_0105 + 60), [])
        sched.finish(*item, "sent", t_0105)
        sched2 = bt.DailyScheduler(self.db)
        self.assertEqual(sched2.check_due(self.det, t_0105 + 120), [])
        self.assertEqual(self.db.get_settings()["scheduler.last_bedtime_date"], item[1])

        t_0702 = _ts_utc8(2026, 11, 25, 7, 2)
        item = ("morning", item[1])
        self.assertEqual(sched2.check_due(self.det, t_0702), [item])
        self.assertTrue(self.db.claim_report(*item))
        self.db.recover_report_deliveries()
        self.assertEqual(sched2.check_due(self.det, t_0702 + 60), [])
        self.assertNotIn("scheduler.last_morning_date", self.db.get_settings())
        self.assertIn("unknown", self.db.get_settings()["scheduler.delivery.morning"])


class TestServiceReliability(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = db_mod.Database(":memory:")
        self.addCleanup(self.db.close)
        self.cfg = _make_cfg(":memory:")
        self.cfg["schedule"]["sleep_window"] = "off"
        self.state = col.MarketState()
        self.det = az.BtcPulseDetector(self.cfg, self.db, self.state)
        self.collector = col.MarketCollector(self.cfg, self.state)

    async def test_report_waits_for_receipt_while_ticker_progresses(self):
        scheduler = bt.DailyScheduler(self.db)
        now = _ts_utc8(2026, 11, 25, 1, 5)
        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        receipt = tg.Future()
        queued = asyncio.Event()

        def slow_report(*args):
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise RuntimeError("timed out waiting for test ticker")
            return "report"

        def enqueue(text):
            queued.set()
            return receipt

        advanced = asyncio.Event()
        orig_tick = self.det.tick

        def tick(ts):
            orig_tick(ts)
            advanced.set()

        with mock.patch.object(scheduler, "_build_report", side_effect=slow_report), mock.patch.object(self.det, "tick", tick):
            job = asyncio.create_task(scheduler.process_due(self.det, self.collector, mock.Mock(send=enqueue), now))
            ticking = asyncio.create_task(bt.ticker(self.det, self.db, self.collector, 0))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                await asyncio.wait_for(advanced.wait(), 3)
                self.assertFalse(job.done())
                release.set()
                await asyncio.wait_for(queued.wait(), 2)
                self.assertNotIn("scheduler.last_bedtime_date", self.db.get_settings())
                self.assertEqual(scheduler.check_due(self.det, now), [])
                receipt.set_result("sent")
                await job
                self.assertEqual(self.db.get_settings()["scheduler.last_bedtime_date"], "2026-11-25")
            finally:
                release.set()
                ticking.cancel()
                job.cancel()
                await asyncio.gather(ticking, job, return_exceptions=True)

    async def test_disabled_queue_full_and_lost_report_ack(self):
        scheduler = bt.DailyScheduler(self.db)
        now = _ts_utc8(2026, 11, 25, 7, 1)
        await scheduler.process_due(self.det, self.collector, None, now)
        settings = self.db.get_settings()
        self.assertTrue(settings["scheduler.delivery.morning"].endswith("disabled"))
        self.assertNotIn("scheduler.last_morning_date", settings)
        notifier = object.__new__(tg.TelegramNotifier)
        notifier.q = tg.queue.Queue(maxsize=1)
        notifier.q.put("occupied")
        with mock.patch.object(scheduler, "_build_report", return_value="report"):
            await scheduler.process_due(self.det, self.collector, notifier, now + 61)
            self.assertTrue(self.db.get_settings()["scheduler.delivery.morning"].endswith("failed"))
            reply = tg.Future()
            reply.set_result("sent")
            sender = mock.Mock()
            sender.send.return_value = reply
            with mock.patch.object(self.db, "set_settings", side_effect=OSError("commit failed")):
                with self.assertRaises(OSError):
                    await scheduler.process_due(self.det, self.collector, sender, now + 122)
            self.db.recover_report_deliveries()
            await scheduler.process_due(self.det, self.collector, sender, now + 183)
            sender.send.assert_called_once()
            self.assertTrue(self.db.get_settings()["scheduler.delivery.morning"].endswith("unknown"))
            self.assertNotIn("scheduler.last_morning_date", self.db.get_settings())

    async def test_supervise_normal_stop_and_unexpected_return(self):
        stop = asyncio.Event()
        task = asyncio.create_task(asyncio.sleep(0))
        with self.assertRaisesRegex(RuntimeError, "unexpectedly"):
            await bt.supervise([task], stop)
        stop.set()
        waiting = asyncio.create_task(asyncio.sleep(100))
        try:
            await bt.supervise([waiting], stop)
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)

    def test_close_commit_failure_rolls_back_and_retries_once(self):
        now = 1700000040
        notifications = []
        self.det.notifier = mock.Mock(send=notifications.append)
        self.det.on_liq(col.Liq(now, now, "BTCUSDT", "USDT", "LONG", 60000, 30, 1800000))
        self.det.tick(now)
        event = self.det.event
        self.det.on_liq(col.Liq(now+1, now+1, "BTCUSDT", "USDT", "LONG", 60000, 1, 60000))
        self.db.conn.execute("CREATE TEMP TRIGGER fail_close BEFORE INSERT ON event_trade_flow "
                             "WHEN NEW.phase='after' BEGIN SELECT RAISE(ABORT, 'fault'); END")
        self.det.tick(now + 90)
        self.assertIs(self.det.event, event)
        self.assertEqual(self.db.find_events(event.id)[0]["status"], "open")
        self.assertEqual(len(self.db.get_timeline(event.id)), 1)
        self.assertEqual(len(notifications), 1)
        self.db.conn.execute("DROP TRIGGER fail_close")
        self.det.tick(now + 91)
        self.assertIsNone(self.det.event)
        self.assertEqual(self.db.find_events(event.id)[0]["status"], "closed")
        self.assertEqual(len(self.db.get_timeline(event.id)), 2)
        self.assertEqual(len(notifications), 2)
        self.assertEqual(len(self.db.pending_retests()), 1)
        self.assertEqual(len(self.db.trade_flows(event.id)), 3)
        self.db.finalize_event(event.to_row(), [("bad",)], [])
        self.assertEqual(len(self.db.get_timeline(event.id)), 2)

    def test_telegram_format_rejection_and_missing_confirmation(self):
        notifier = object.__new__(tg.TelegramNotifier)
        bad_format = urllib.error.HTTPError("https://example.invalid", 400, "Bad Request", {},
                                            io.BytesIO(b'{"description":"cannot parse entities"}'))
        with mock.patch.object(notifier, "_post", side_effect=[bad_format, True]) as post:
            self.assertEqual(notifier.delivery_result("sample"), "sent")
            self.assertEqual([c.args[1] for c in post.call_args_list], ["MarkdownV2", None])
        with mock.patch.object(notifier, "_post", return_value=False) as post:
            self.assertEqual(notifier.delivery_result("sample"), "unknown")
            post.assert_called_once()

    def test_retest_backfill_uses_only_original_interval(self):
        start = 1700000040
        spec = {"status": "pending", "start_ts": start, "deadline_ts": start + 120, "side": "SHORT",
                "cluster_low": 60000, "cluster_high": 60020, "extreme": 60040}
        self.db.upsert_metric_1m({"minute_ts": start, "usdt_high": 60020, "usdt_low": 60000, "usdt_close": 60000})
        def bar(ts):
            return [ts * 1000, "60000", "60080", "59990", "60010", 0, 0, 0, 0, 0, 0]
        with mock.patch.object(self.collector.fapi, "get", return_value=[bar(start + 60), bar(start + 120)]) as get:
            bars = self.collector.recover_retest_bars(self.db, spec)
            self.assertEqual(get.call_args.args[1]["startTime"], (start + 60) * 1000)
            self.assertEqual(sorted(b.minute_idx * 60 for b in bars), [start, start + 60])
            result = az.evaluate_retest(spec, self.state, start + 3600, recovered=bars)
            self.assertEqual(result["status"], "invalidated")
            self.collector.recover_retest_bars(self.db, spec)
            get.assert_called_once()
            self.assertIsNone(self.state.klines.latest_bar("USDT"))

    async def test_expired_gap_survives_restart_and_backfill_finishes_once(self):
        now = 1700000040
        self.det.on_liq(col.Liq(now, now, "BTCUSDT", "USDT", "LONG", 60000, 30, 1800000))
        self.det.on_liq(col.Liq(now + 1, now + 1, "BTCUSDT", "USDT", "LONG", 60010, 1, 60000))
        self.det.tick(now)
        event_id = self.det.event.id
        self.det.tick(now + 90)
        restarted = az.BtcPulseDetector(self.cfg, self.db, self.state, collector=self.collector)
        spec = restarted._retests[event_id][1]["retest"]
        start, deadline = int(spec["start_ts"]), int(spec["deadline_ts"])
        restarted.tick(deadline + 120)
        self.assertEqual(len(self.db.pending_retests()), 1)
        rows = [[t * 1000, 60000, 60005, 60000, 60000, 0, 0, 0, 0, 0, 0] for t in range(start, deadline, 60)]
        done = asyncio.Event()
        finish = restarted._finish_retest
        def complete(*args):
            finish(*args)
            done.set()
        with mock.patch.object(self.collector.fapi, "get", return_value=rows), mock.patch.object(restarted, "_finish_retest", complete):
            job = asyncio.create_task(restarted.recover_retest_loop())
            try:
                await asyncio.wait_for(done.wait(), 2)
            finally:
                job.cancel()
                await asyncio.gather(job, return_exceptions=True)
        result = json.loads(self.db.find_events(event_id)[0]["analysis_json"])["retest"]
        self.assertEqual((result["status"], result["result_ts"]), ("expired", deadline))
        self.assertEqual(self.db.pending_retests(), [])

    def test_entry_point_exits_nonzero_on_detection_fault(self):
        code = """
import asyncio, sys
from unittest.mock import patch
import btctrace as b
from config import DEFAULTS
cfg = {k: dict(v) for k, v in DEFAULTS.items()}
cfg["safety"]["enable_singleton_lock"] = False
cfg["storage"]["path"] = ":memory:"
async def wait(*args, **kwargs):
    await asyncio.Event().wait()
C = b.MarketCollector
with patch.object(b, "load_config", return_value=cfg), patch.object(b, "make_notifier", return_value=None), \\
     patch.object(b, "make_command_poller", return_value=None), patch.object(C, "ws_stream_loop", wait), \\
     patch.object(C, "ws_bybit_loop", wait), patch.object(C, "ws_okx_loop", wait), \\
     patch.object(C, "warmup", return_value=dict(klines=0, oi_hours=0, ls_points=0, errors=[])), \\
     patch.object(b.BtcPulseDetector, "tick", side_effect=RuntimeError("injected detection fault")):
    cfg["schedule"].update(bedtime_report_time="off", morning_report_time="off")
    b.main()
"""
        result = subprocess.run([sys.executable, "-B", "-X", "utf8", "-c", code], cwd=ROOT,
                                capture_output=True, encoding="utf-8", timeout=12)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("injected detection fault", result.stderr)
        self.assertIn("shutdown complete", result.stderr)

    def test_start_budget_blocks_after_the_window_fills(self) -> None:
        now = 1_700_000_000.0
        self.assertTrue(bt.admit_service_start(self.db, now=now, limit=0, window_s=600).allowed)
        for _ in range(3):
            admitted = bt.admit_service_start(self.db, now=now, limit=3, window_s=600)
            self.assertTrue(admitted.allowed)
            now += 5
        blocked = bt.admit_service_start(self.db, now=now, limit=3, window_s=600)
        self.assertFalse(blocked.allowed)
        self.assertEqual(blocked.recent, 3)
        self.db.set_settings({"service.starts": "not-json"})
        recovered = bt.admit_service_start(self.db, now=now, limit=3, window_s=600)
        self.assertTrue(recovered.allowed)
        self.assertTrue(bt.admit_service_start(self.db, now=now + 601, limit=3, window_s=600).allowed)

    async def test_restart_limit_holds_without_warmup_and_reports_interrupt(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = str(Path(tmp.name) / "hold.db")
        cfg = _make_cfg(path)
        cfg["safety"]["start_limit_count"] = 1
        cfg["safety"]["start_limit_window_seconds"] = 600
        cfg["telegram"]["notify_on_start"] = False
        cfg["telegram"]["commands_enabled"] = False
        db = db_mod.Database(path)
        db.conn.execute(
            "INSERT INTO events(id, started_at, status) VALUES('open-1', ?, 'open')",
            (1_700_000_000,),
        )
        db.conn.commit()
        bt.admit_service_start(db, now=time.time(), limit=1, window_s=600)
        db.close()
        sent = []

        class Notifier:
            timeout = 2

            def send(self, text):
                sent.append(text)
                fut = tg.Future()
                fut.set_result("sent")
                return fut

            def close(self, timeout=8):
                return None

        async def awaken(stop):
            stop.set()

        async def no_shutdown(self):
            return None

        with mock.patch.object(bt, "make_notifier", return_value=Notifier()), \
             mock.patch.object(bt, "allow_start_notify", return_value=False), \
             mock.patch.object(bt, "_wait_for_shutdown", awaken), \
             mock.patch("asyncio.BaseEventLoop.shutdown_default_executor", no_shutdown), \
             mock.patch.object(bt.MarketCollector, "warmup", side_effect=AssertionError("warmup")):
            await bt.run(cfg, simulate=False)

        self.assertEqual([text for text in sent if "未收口事件已中断" in text or "本次不再请求交易所" in text], sent)
        self.assertIn("未收口事件已中断", sent[0])
        self.assertIn("本次不再请求交易所", sent[1])
        saved = db_mod.Database(path)
        self.addCleanup(saved.close)
        self.assertNotIn("service.starts", saved.get_settings())
        self.assertEqual(saved.find_events("open-1")[0]["status"], "interrupted")

    def test_restart_command_clears_the_start_limit(self) -> None:
        self.assertEqual(tg.command_verb("/restart@BTCTraceBot"), "/restart")
        self.assertIn("/restart", tg.msg_help())
        self.assertIn("正在重新启动", tg.handle_telegram_command(self.det, "/restart", "1"))
        self.assertIn("/restart", tg.msg_paused_hint())
        stop = asyncio.Event()

        class Loop:
            def call_soon_threadsafe(self, fn):
                fn()

        class Note:
            def send(self, text):
                self.text = text
                fut = tg.Future()
                fut.set_result("sent")
                return fut

        note = Note()
        bt.admit_service_start(self.db, now=time.time(), limit=1, window_s=600)
        bt.request_service_restart(self.db, Loop(), stop, note)
        self.assertTrue(stop.is_set())
        self.assertNotIn("service.starts", self.db.get_settings())
        self.assertIn("正在重新启动", note.text)

    async def test_paused_process_restarts_from_telegram_without_warmup(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = str(Path(tmp.name) / "restart.db")
        cfg = _make_cfg(path)
        cfg["safety"]["start_limit_count"] = 1
        cfg["safety"]["start_limit_window_seconds"] = 600
        cfg["telegram"]["commands_enabled"] = True
        db = db_mod.Database(path)
        bt.admit_service_start(db, now=time.time(), limit=1, window_s=600)
        db.close()
        sent = []
        captured = {}

        class Notifier:
            timeout = 2

            def send(self, text):
                sent.append(text)
                fut = tg.Future()
                fut.set_result("sent")
                return fut

            def close(self, timeout=8):
                return None

        class Poller:
            def start(self):
                return None

            def close(self, timeout=0.5):
                return None

        def factory(cfg, notifier, on_command):
            captured["fn"] = on_command
            return Poller()

        async def drive(stop):
            captured["fn"]("/check", "1", "9")
            self.assertFalse(stop.is_set())
            captured["fn"]("/restart@bot", "1", "9")
            await asyncio.wait_for(stop.wait(), 1)

        async def no_shutdown(self):
            return None

        with mock.patch.object(bt, "make_notifier", return_value=Notifier()), \
             mock.patch.object(bt, "make_command_poller", factory), \
             mock.patch.object(bt, "_wait_for_shutdown", drive), \
             mock.patch("asyncio.BaseEventLoop.shutdown_default_executor", no_shutdown), \
             mock.patch.object(bt.MarketCollector, "warmup", side_effect=AssertionError("warmup")):
            await bt.run(cfg, simulate=False)

        self.assertTrue(any("发送 /restart" in text for text in sent))
        self.assertTrue(any("当前已暂停交易所连接" in text for text in sent))
        self.assertTrue(any("正在重新启动" in text for text in sent))
        saved = db_mod.Database(path)
        self.addCleanup(saved.close)
        self.assertNotIn("service.starts", saved.get_settings())

    async def test_manual_start_resets_budget_and_interrupt_precedes_warmup(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = str(Path(tmp.name) / "manual.db")
        cfg = _make_cfg(path)
        cfg["safety"]["start_limit_count"] = 1
        cfg["safety"]["start_limit_window_seconds"] = 600
        cfg["telegram"]["notify_on_start"] = False
        cfg["telegram"]["commands_enabled"] = False
        db = db_mod.Database(path)
        db.conn.execute(
            "INSERT INTO events(id, started_at, status) VALUES('open-2', ?, 'open')",
            (1_700_000_000,),
        )
        db.conn.commit()
        bt.admit_service_start(db, now=time.time(), limit=1, window_s=600)
        db.close()
        order = []

        class Notifier:
            timeout = 2

            def send(self, text):
                order.append(text)
                fut = tg.Future()
                fut.set_result("sent")
                return fut

            def close(self, timeout=8):
                return None

        def warmup(self, db=None, hours_kline=8):
            order.append("warmup")
            return {"klines": 0, "oi_hours": 0, "ls_points": 0, "cb_points": 0, "errors": []}

        async def idle(*args, **kwargs):
            await asyncio.Event().wait()

        async def stop_soon(tasks, stop):
            stop.set()

        async def no_shutdown(self):
            return None

        previous = os.environ.get("BTCTRACE_MANUAL_START")
        os.environ["BTCTRACE_MANUAL_START"] = "1"
        try:
            with mock.patch.object(bt, "make_notifier", return_value=Notifier()), \
                 mock.patch.object(bt, "allow_start_notify", return_value=False), \
                 mock.patch.object(bt, "supervise", stop_soon), \
                 mock.patch.object(bt, "ticker", idle), \
                 mock.patch.object(bt.MarketCollector, "warmup", warmup), \
                 mock.patch.object(bt.MarketCollector, "ws_stream_loop", idle), \
                 mock.patch.object(bt.MarketCollector, "ws_bybit_loop", idle), \
                 mock.patch.object(bt.MarketCollector, "ws_okx_loop", idle), \
                 mock.patch.object(bt.MarketCollector, "rest_poll_loop", idle), \
                 mock.patch.object(bt.DailyScheduler, "poll", idle), \
                 mock.patch.object(az.BtcPulseDetector, "recover_retest_loop", idle), \
                 mock.patch("asyncio.BaseEventLoop.shutdown_default_executor", no_shutdown):
                await bt.run(cfg, simulate=False)
        finally:
            if previous is None:
                os.environ.pop("BTCTRACE_MANUAL_START", None)
            else:
                os.environ["BTCTRACE_MANUAL_START"] = previous

        notice = next(i for i, item in enumerate(order) if isinstance(item, str) and "未收口事件已中断" in item)
        self.assertLess(notice, order.index("warmup"))
        self.assertNotIn("本次不再请求交易所", "".join(item for item in order if isinstance(item, str)))


class TestTelegramCommandsAndHygiene(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "cmd.db")
        self.db = db_mod.Database(self.db_path)
        self.cfg = _make_cfg(self.db_path)
        self.state = col.MarketState()
        self.det = az.BtcPulseDetector(self.cfg, self.db, self.state)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_retest_uses_existing_telegram_commands(self) -> None:
        now = _ts_utc8(2026, 11, 25, 14, 0)
        cfg = _make_cfg(self.db.path)
        cfg["scoring"]["retest_minutes"] = 12
        det = az.BtcPulseDetector(cfg, self.db, col.MarketState())

        def command(text: str) -> str:
            return tg.handle_telegram_command(det, text, "123", now=now)

        self.assertNotIn("retest", [c["command"] for c in tg.BOT_COMMANDS])
        self.assertIn("/set retest 15", command("/help"))
        self.assertIn("收口复测: 12m", command("/status"))
        initial = det.get_params()
        self.assertIn("须在", command("/set retest 61"))
        self.assertIn("整数", command("/set retest 1.5"))
        self.assertEqual(det.get_params(), initial)
        self.assertIn("关闭", command("/set retest 0"))
        self.assertEqual(det.get_params(), {**initial, "retest_minutes": 0})
        self.assertIn("收口复测: 关闭", command("/status"))
        self.assertIn("15m", command("/set retest 15"))
        det.on_liq(col.Liq(now, now, "BTCUSDT", "USDT", "LONG", 60_000, 30, 1_800_000))
        det.on_liq(col.Liq(now + 1, now + 1, "BTCUSDT", "USDT", "LONG", 60_010, 1, 60_000))
        det.tick(now)
        ev = det.event
        self.assertIsNotNone(ev)
        det.tick(now + 90)
        retest = ev.analysis["retest"]
        self.assertEqual(retest["deadline_ts"] - retest["start_ts"], 15 * 60)
        self.assertIn("12m", command("/reset retest"))
        self.assertEqual(det.get_params(), initial)
        self.assertNotIn("param.retest_minutes", self.db.get_settings("param."))

    def test_commands_set_reset_check_night_events(self) -> None:
        now = _ts_utc8(2026, 11, 25, 14, 0)
        self.assertIn("readme", [c["command"] for c in tg.BOT_COMMANDS])
        readme_msg = tg.handle_telegram_command(self.det, "/readme", "123", now=now)
        self.assertIn("BTCTrace v2 功能简介", readme_msg)
        self.assertIn("安全护盾", readme_msg)
        self.assertIn("接针衰竭评分", tg._plain(readme_msg))
        self.assertIn("BTCTrace 指令说明", tg.handle_telegram_command(self.det, "/help", "123", now=now))
        pstats = tg.get_process_stats()
        self.assertGreaterEqual(pstats["cpu_pct"], 0.0)
        self.assertIsNotNone(pstats["rss_mb"])
        self.assertGreater(pstats["rss_mb"], 0.0)
        status_msg = tg.handle_telegram_command(self.det, "/status", "123", now=now)
        self.assertIn("BTCTrace 实时面板", status_msg)
        self.assertIn("资源占用", status_msg)
        self.assertIn("CPU", status_msg)
        self.assertIn("MB", tg._plain(status_msg))
        self.assertIsNone(tg.handle_telegram_command(self.det, "/status@OtherBot", "-1001", bot_username="MyBot"))

        chk = tg.handle_telegram_command(self.det, "/check", "123", now=now)
        self.assertIn("即时风险体检", chk)
        self.assertIn("风险待定", chk)
        self.assertNotIn("/100", chk)

        ngt = tg.handle_telegram_command(self.det, "/night 8", "123", now=now)
        self.assertIn("8h", ngt)
        self.assertIn("区间复盘", ngt)
        self.assertNotIn("拆对冲指南", ngt)

        ev_msg = tg.handle_telegram_command(self.det, "/events", "123", now=now)
        self.assertIn("暂未记录", ev_msg)

        set_msg = tg.handle_telegram_command(
            self.det,
            "/set usd 300k bedtime 01:15",
            "123",
            now=now,
        )
        self.assertIn("参数已更新", set_msg)
        self.assertEqual(self.det.min_total, 300_000.0)
        self.assertEqual(self.det.bedtime_time, "01:15")
        self.db.set_settings({
            "param.night_multiplier": "3.0",
            "param.sleep_window": '"01:30-07:00"',
            "param.night_mute_alerts": "false",
        })
        for text in ("/set night_mult 2.5x", "/set sleep 01:30-07:00", "/reset night_mute"):
            reply = tg.handle_telegram_command(self.det, text, "123", now=now)
            self.assertIn("已取消", reply)
            self.assertNotIn("未知参数", reply)
        self.assertEqual(self.db.get_settings(prefix="param.night"), {})
        self.assertEqual(self.db.get_settings(prefix="param.sleep"), {})
        removed = self.det.load_persisted_params()
        self.assertIn("min_total_usd", removed)
        self.assertNotIn("param.night_mute_alerts", self.db.get_settings(prefix="param."))

        # Persistence across fresh detector
        det2 = az.BtcPulseDetector(_make_cfg(self.db_path), self.db, self.state)
        loaded = det2.load_persisted_params()
        self.assertIn("min_total_usd", loaded)
        self.assertEqual(det2.min_total, 300_000.0)
        self.assertEqual(det2.bedtime_time, "01:15")

        # Reset back to defaults
        tg.handle_telegram_command(self.det, "/reset", "123", now=now)
        self.assertEqual(self.det.min_total, 1_500_000.0)
        self.assertEqual(self.det.bedtime_time, "01:00")
        self.assertEqual(self.db.get_settings(prefix="param."), {})

    def test_corrupt_db_settings_ignored_safely(self) -> None:
        self.db.set_settings({
            "param.unknown_key": "1",
            "param.min_total_usd": "bad-json",
            "param.bedtime_report_time": json.dumps("99:99"),
            "param.quiet_seconds": json.dumps(45.0),
        })
        loaded = self.det.load_persisted_params()
        self.assertEqual(loaded, ["quiet_seconds"])
        self.assertEqual(self.det.quiet, 45.0)

    def test_shell_scripts_lf_and_yaml_configs(self) -> None:
        for sh in ("start.sh", "check.sh"):
            raw = (ROOT / sh).read_bytes()
            self.assertNotIn(b"\r", raw, f"{sh} contains CRLF!")

        for yml in ("config.example.yaml", "config.yaml"):
            if yml == "config.yaml" and not (ROOT / yml).exists():
                continue
            text = (ROOT / yml).read_text(encoding="utf-8")
            parsed = cfg_mod._mini_yaml(text)
            self.assertIn("source", parsed)
            self.assertIn("detection", parsed)
            self.assertIn("schedule", parsed)
            loaded = cfg_mod.load_config(str(ROOT / yml))
            self.assertEqual(loaded["schedule"]["bedtime_report_time"], "01:00")
            self.assertEqual(loaded["schedule"]["morning_report_time"], "07:00")

    def test_telegram_read_timeout_is_unknown_and_explicit_429_retries(self) -> None:
        notifier = tg.TelegramNotifier("123:ABC", "456", timeout=20.0)
        try:
            class _OkResp:
                def read(self) -> bytes:
                    return b'{"ok":true,"result":{"message_id":42}}'
                def __enter__(self):
                    return self
                def __exit__(self, *args):
                    return False

            err_429 = urllib.error.HTTPError(
                "https://api.telegram.org/bot123:ABC/sendMessage",
                429,
                "Too Many Requests",
                {},
                io.BytesIO(json.dumps({"ok": False, "parameters": {"retry_after": 32}}).encode("utf-8")),
            )
            calls = [TimeoutError("read timed out"), err_429, _OkResp()]
            sleeps: list[float] = []

            def fake_urlopen(req, timeout=20.0):
                self.assertEqual(timeout, 20.0)
                nxt = calls.pop(0)
                if isinstance(nxt, Exception):
                    raise nxt
                return nxt

            with mock.patch("telegram_bot.urllib.request.urlopen", side_effect=fake_urlopen):
                with mock.patch("telegram_bot.time.sleep", side_effect=lambda s: sleeps.append(s)):
                    self.assertEqual(notifier.delivery_result("uncertain"), "unknown")
                    self.assertEqual(len(calls), 2)
                    ok = notifier.deliver("explicit rejection")

            self.assertTrue(ok)
            self.assertEqual(sleeps, [33.0])
        finally:
            notifier.close(1.0)


class TestMultiExchangeAndSafetyNet(unittest.TestCase):
    def test_parse_bybit_linear_and_inverse_liquidations(self) -> None:
        # Linear BTCUSDT: side="Buy" means a LONG position was liquidated
        lin_msg = {
            "topic": "allLiquidation.BTCUSDT",
            "ts": 1700000000123,
            "data": [
                {"T": 1700000000100, "s": "BTCUSDT", "S": "Buy", "v": "1.5", "p": "60000"},
                {"T": 1700000000105, "s": "ETHUSDT", "S": "Sell", "v": "10", "p": "3000"},
            ],
        }
        res_lin = col.parse_bybit_liquidations(lin_msg)
        self.assertEqual(len(res_lin), 1)
        self.assertEqual(res_lin[0].exchange, "bybit")
        self.assertEqual(res_lin[0].market, "USDT")
        self.assertEqual(res_lin[0].side, "LONG")
        self.assertAlmostEqual(res_lin[0].notional_usd, 90_000.0, places=2)

        # Inverse BTCUSD: v is USD contract size ($1/contract)
        inv_msg = {
            "topic": "allLiquidation.BTCUSD",
            "data": [{"T": 1700000000200, "s": "BTCUSD", "S": "Sell", "v": "50000", "p": "62500"}],
        }
        res_inv = col.parse_bybit_liquidations(inv_msg)
        self.assertEqual(len(res_inv), 1)
        self.assertEqual(res_inv[0].exchange, "bybit")
        self.assertEqual(res_inv[0].market, "COINM")
        self.assertEqual(res_inv[0].side, "SHORT")
        self.assertAlmostEqual(res_inv[0].notional_usd, 50_000.0, places=2)
        self.assertAlmostEqual(res_inv[0].qty_btc, 0.8, places=4)

    def test_liquidation_parsing_does_not_replace_missing_fill_time(self) -> None:
        now = 1_700_000_010.0
        publish_time = int(now * 1000)
        with mock.patch.object(col.time, "time", return_value=now):
            binance = col.parse_btc_force_order({
                "e": "forceOrder", "E": publish_time,
                "o": {"s": "BTCUSDT", "S": "BUY", "ap": "60000", "z": "1"},
            })
            bybit = col.parse_bybit_liquidations({
                "topic": "allLiquidation.BTCUSDT", "ts": publish_time,
                "data": [{"s": "BTCUSDT", "S": "Sell", "p": "60000", "v": "1", "T": "nan"}],
            })[0]
            okx = col.parse_okx_liquidations({
                "arg": {"channel": "liquidation-orders"},
                "data": [{"instId": "BTC-USDT-SWAP", "ts": publish_time,
                          "details": [{"posSide": "short", "bkPx": "60000", "sz": "1"}]}],
            })[0]
        for liq in (binance, bybit, okx):
            self.assertEqual(liq.arrival, now)
            self.assertEqual(col.liquidation_time_issue(liq.ts, liq.arrival, 60), "missing_event_time")

    def test_parse_okx_swap_contracts(self) -> None:
        okx_msg = {
            "arg": {"channel": "liquidation-orders", "instType": "SWAP"},
            "data": [
                {
                    "instId": "BTC-USDT-SWAP",
                    "details": [
                        {"posSide": "long", "side": "sell", "bkPx": "60000", "sz": "25", "ts": "1700000001000"}
                    ],
                },
                {
                    "instId": "BTC-USD-SWAP",
                    "details": [
                        {"posSide": "short", "side": "buy", "bkPx": "60000", "sz": "30", "ts": "1700000001100"}
                    ],
                },
                {
                    "instId": "BTC-USDC-SWAP",
                    "details": [
                        {"posSide": "net", "side": "sell", "bkPx": "60000", "sz": "10", "ts": "1700000001200"}
                    ],
                },
                {
                    "instId": "ETH-USDT-SWAP",
                    "details": [
                        {"posSide": "long", "side": "sell", "bkPx": "3000", "sz": "50", "ts": "1700000001300"}
                    ],
                },
            ],
        }
        liqs = col.parse_okx_liquidations(okx_msg)
        self.assertEqual(len(liqs), 3)
        by_sym = {x.symbol: x for x in liqs}
        self.assertEqual(by_sym["BTC-USDT-SWAP"].exchange, "okx")
        self.assertEqual(by_sym["BTC-USDT-SWAP"].market, "USDT")
        self.assertEqual(by_sym["BTC-USDT-SWAP"].side, "LONG")
        self.assertAlmostEqual(by_sym["BTC-USDT-SWAP"].qty_btc, 0.25, places=4)
        self.assertAlmostEqual(by_sym["BTC-USDT-SWAP"].notional_usd, 15_000.0, places=2)

        self.assertEqual(by_sym["BTC-USD-SWAP"].market, "COINM")
        self.assertEqual(by_sym["BTC-USD-SWAP"].side, "SHORT")
        self.assertAlmostEqual(by_sym["BTC-USD-SWAP"].notional_usd, 3_000.0, places=2)

        self.assertEqual(by_sym["BTC-USDC-SWAP"].market, "USDC")
        self.assertEqual(by_sym["BTC-USDC-SWAP"].side, "LONG")

    def test_exchange_rest_safety_net_and_circuit_breaker(self) -> None:
        alerts: list[tuple[str, float, str]] = []
        client = col.ExchangeREST(
            "https://www.okx.com",
            name="test_okx",
            max_rpm=10,
            min_gap_s=0.0,
            on_circuit_trip=lambda n, p, r: alerts.append((n, p, r)),
        )

        class _FakeResp:
            def __init__(self, body: dict, headers: dict | None = None) -> None:
                self._raw = json.dumps(body).encode("utf-8")
                self.headers = headers or {}
            def read(self) -> bytes:
                return self._raw
            def __enter__(self):
                return self
            def __exit__(self, *args):
                return False

        # 1) Escalating 300 -> 900 -> 1800 on OKX code 50011, L3 triggers alert
        with mock.patch(
            "collector.urllib.request.urlopen",
            side_effect=lambda req, timeout=15.0: _FakeResp({"code": "50011", "msg": "Too Many Requests"}),
        ):
            for expected_pause in (300.0, 900.0, 1800.0):
                client.blocked_until = 0.0
                with self.assertRaises(col.RestBlocked):
                    client.get("/api/v5/test")
                self.assertAlmostEqual(client.status_dict()["blocked_remaining_s"], expected_pause, delta=5.0)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0][0], "test_okx")
        self.assertEqual(alerts[0][1], 1800.0)

        # Blocked check while timer active
        with self.assertRaises(col.RestBlocked):
            client.get("/api/v5/test")

        # Recovery resets consecutive trips once 1800s elapsed since last trip
        client.blocked_until = 0.0
        client._last_trip_ts -= 1900.0
        with mock.patch(
            "collector.urllib.request.urlopen",
            side_effect=lambda req, timeout=15.0: _FakeResp({"code": "0", "data": []}),
        ):
            res = client.get("/api/v5/test")
        self.assertEqual(res["code"], "0")
        self.assertEqual(client.status_dict()["consecutive_trips"], 0)

        # 2) Local RPM guard blocks once max_rpm reached in 60s
        rpm_client = col.ExchangeREST("https://api.bybit.com", name="rpm_test", max_rpm=2, min_gap_s=0.0)
        with mock.patch(
            "collector.urllib.request.urlopen",
            side_effect=lambda req, timeout=15.0: _FakeResp({"retCode": 0}),
        ):
            rpm_client.get("/a")
            rpm_client.get("/b")
            with self.assertRaises(col.RestBlocked):
                rpm_client.get("/c")

        # 3) Binance weight hard limit watermark pauses immediately
        bn = col.ExchangeREST(
            "https://fapi.binance.com",
            name="binance_fapi",
            max_rpm=30,
            min_gap_s=0.0,
            weight_soft=1400,
            weight_hard=1800,
        )
        with mock.patch(
            "collector.urllib.request.urlopen",
            side_effect=lambda req, timeout=15.0: _FakeResp({"openInterest": "100"}, {"X-MBX-USED-WEIGHT-1M": "1850"}),
        ):
            bn.get("/fapi/v1/openInterest")
        self.assertGreater(bn.status_dict()["blocked_remaining_s"], 100.0)

    def test_global_oi_apples_to_apples_delta_and_cb_premium(self) -> None:
        st = col.MarketState()
        t0 = 1700000000.0
        # t0: BN 100k + BB 80k + OKX 60k = 240k
        st.record_oi_snapshot(
            t0,
            60_000.0,
            15_000.0,
            25_000.0,
            oi_bybit_usdt=60_000.0,
            oi_bybit_coinm=20_000.0,
            oi_okx_usdt=45_000.0,
            oi_okx_coinm=15_000.0,
        )
        # t1: BN drops to 98k (-2k), BB drops to 78k (-2k), OKX missing in snapshot
        st.record_oi_snapshot(
            t0 + 900.0,
            59_000.0,
            14_500.0,
            24_500.0,
            oi_bybit_usdt=58_500.0,
            oi_bybit_coinm=19_500.0,
            oi_okx_usdt=None,
            oi_okx_coinm=None,
        )
        s_sum, e_sum, d_btc, d_pct = st.global_oi_delta(t0)
        # Apples-to-apples compares (BN+BB): 176k vs 180k = -4,000 BTC (-2.22%), NOT -64k!
        self.assertAlmostEqual(s_sum, 180_000.0, places=2)
        self.assertAlmostEqual(e_sum, 176_000.0, places=2)
        self.assertAlmostEqual(d_btc, -4_000.0, places=2)
        self.assertAlmostEqual(d_pct, -4_000.0 / 180_000.0 * 100.0, places=2)

        prem = st.record_cb_premium(t0 + 900.0, 60_060.0, 60_000.0)
        self.assertAlmostEqual(prem, 0.10, places=4)
        self.assertAlmostEqual(st.cb_premium_avg(1.0, t0 + 900.0), 0.10, places=4)

    def test_sqlite_v1_to_v2_migration_preserves_existing_rows(self) -> None:
        import sqlite3

        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "legacy_v1.db")
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE liquidations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL, symbol TEXT NOT NULL, market TEXT NOT NULL,
                    side TEXT NOT NULL, price REAL NOT NULL, qty_btc REAL NOT NULL,
                    notional_usd REAL NOT NULL
                );
                CREATE TABLE events (
                    id TEXT PRIMARY KEY, started_at REAL NOT NULL, ended_at REAL,
                    status TEXT NOT NULL, trigger_reason TEXT NOT NULL, trigger_total_usd REAL NOT NULL,
                    dominant_side TEXT NOT NULL, total_usd REAL NOT NULL, peak_window_usd REAL NOT NULL,
                    long_usd REAL NOT NULL, short_usd REAL NOT NULL, usdt_usd REAL NOT NULL,
                    usdc_usd REAL NOT NULL, coinm_usd REAL NOT NULL, n_liquidations INTEGER NOT NULL,
                    active_seconds INTEGER NOT NULL, vwap_price REAL, price_low REAL, price_high REAL,
                    cluster_low REAL, cluster_high REAL, cluster_usd REAL, cluster_share_pct REAL,
                    exhaustion_score REAL, verdict TEXT, analysis_json TEXT
                );
                CREATE TABLE event_timeline (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL, ts REAL NOT NULL, symbol TEXT NOT NULL,
                    market TEXT NOT NULL, side TEXT NOT NULL, price REAL NOT NULL,
                    qty_btc REAL NOT NULL, notional_usd REAL NOT NULL
                );
                CREATE TABLE btc_metrics_1m (
                    minute_ts INTEGER PRIMARY KEY, spot_close REAL,
                    oi_usdt_btc REAL, oi_usdc_btc REAL, oi_coinm_btc REAL, oi_total_btc REAL,
                    usdt_basis_pct REAL, coinm_basis_pct REAL,
                    usdt_funding_pct REAL, coinm_funding_pct REAL,
                    spot_vol_usd REAL, spot_delta_usd REAL,
                    perp_vol_usd REAL, perp_delta_usd REAL,
                    global_ls_usdt REAL, top_ls_usdt REAL, top_ls_coinm REAL
                );
                CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at REAL NOT NULL);
                INSERT INTO btc_metrics_1m (minute_ts, spot_close, oi_total_btc) VALUES (1700000040, 60000.0, 130000.0);
                INSERT INTO settings (key, value, updated_at) VALUES ('param.min_total_usd', '900000', 1700000040.0);
                """
            )
            conn.commit()
            conn.close()

            migrated = db_mod.Database(db_path)
            try:
                cols_m = {r["name"] for r in migrated.conn.execute("PRAGMA table_info(btc_metrics_1m)").fetchall()}
                cols_e = {r["name"] for r in migrated.conn.execute("PRAGMA table_info(events)").fetchall()}
                self.assertTrue({"oi_bybit_btc", "oi_okx_btc", "oi_global_btc", "coinbase_premium_pct"} <= cols_m)
                self.assertTrue({"binance_usd", "bybit_usd", "okx_usd", "n_exchanges"} <= cols_e)
                old_row = migrated.conn.execute("SELECT oi_total_btc FROM btc_metrics_1m WHERE minute_ts=1700000040").fetchone()
                self.assertAlmostEqual(old_row["oi_total_btc"], 130000.0)
                self.assertEqual(migrated.get_settings("param."), {"param.min_total_usd": "900000"})
            finally:
                migrated.close()

    def test_multi_exchange_exhaustion_and_status_safety_line(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_cfg(str(Path(tmp) / "test.db"))
            cfg["schedule"]["sleep_window"] = "off"
            db = db_mod.Database(cfg["storage"]["path"])
            st = col.MarketState()
            collector = col.MarketCollector(cfg, st)
            det = az.BtcPulseDetector(cfg, db, st, collector=collector)
            try:
                now = time.time()
                t0 = now - 60.0
                st.record_oi_snapshot(
                    t0 - 900.0,
                    80_000.0,
                    20_000.0,
                    28_000.0,
                    oi_bybit_usdt=52_000.0,
                    oi_bybit_coinm=18_000.0,
                    oi_okx_usdt=39_000.0,
                    oi_okx_coinm=13_000.0,
                )
                st.record_oi_snapshot(
                    now,
                    79_000.0,
                    19_700.0,
                    27_600.0,
                    oi_bybit_usdt=51_200.0,
                    oi_bybit_coinm=17_800.0,
                    oi_okx_usdt=38_400.0,
                    oi_okx_coinm=12_800.0,
                )
                with st._lock:
                    st.usdt_basis_pct = -0.09
                    st.usdt_funding_pct = -0.01
                    st.bybit_funding_pct = -0.008
                    st.okx_funding_pct = -0.009
                    st.global_ls_usdt = 0.90
                st.record_cb_premium(now, 60_050.0, 60_000.0)
                m = int(now // 60)
                for offset in range(4, 0, -1):
                    st.klines.upsert("SPOT", col.Bar1m(
                        m - offset, 60_000, 60_100, 59_950, 60_000, 2_000_000, 1_300_000, 600_000,
                        received_at=now - 1,
                    ))
                st.klines.upsert("USDT", col.Bar1m(
                    m - 1, 59_950, 60_050, 59_900, 59_950, 4_000_000, 1_500_000, -1_000_000,
                    received_at=now - 1,
                ))

                for liq in (
                    col.Liq(t0 + 1, t0 + 1, "BTCUSDT", "USDT", "LONG", 60_000, 10.0, 600_000, exchange="binance"),
                    col.Liq(t0 + 2, t0 + 2, "BTCUSD_PERP", "COINM", "LONG", 59_995, 5.0, 300_000, exchange="binance"),
                    col.Liq(t0 + 3, t0 + 3, "BTCUSDT", "USDT", "LONG", 59_980, 10.0, 600_000, exchange="bybit"),
                    col.Liq(t0 + 4, t0 + 4, "BTC-USDT-SWAP", "USDT", "LONG", 59_990, 8.0, 480_000, exchange="okx"),
                ):
                    det.on_liq(liq)
                det.tick(now)
                self.assertIsNotNone(det.event)
                res = det.event.analysis
                self.assertEqual(res["n_exchanges"], 3)
                self.assertEqual(res["resonance_tag"], "观测到 3 所 · Binance 占 45%")
                self.assertGreaterEqual(res["score"], 65.0)

                status_txt = tg.msg_status(det, st, now=now)
                self.assertIn("有效合约持仓量", status_txt)
                self.assertIn("Coinbase 对 Binance 现货溢价", status_txt)
                self.assertIn("REST 退避状态", status_txt)
                open_txt = tg.msg_event_open(det.event, det.window_s)
                self.assertIn("完整金额路径", open_txt)
                self.assertIn("观测到 3 所", open_txt)
                self.assertIn("Binance $900.0K · Bybit $600.0K · OKX $480.0K", tg._plain(open_txt))
                self.assertIn("⚖️ 强平金额占比", open_txt)
                self.assertNotIn("本事件强平密集带", open_txt)
                self.assertNotIn("同口径 ΔOI", open_txt)
                self.assertNotIn("5 分钟主动成交净额", open_txt)
                self.assertIn("衰竭评分", open_txt)
                self.assertIn("完整金额路径", status_txt)
                self.assertIn("密度路径 ≥ $750.0K", tg._plain(status_txt))
                self.assertIn("precursor", res)
                self.assertIn("magnets", res)
            finally:
                det.shutdown()
                db.close()


class TestReadOnlyCliWhileServiceRuns(unittest.TestCase):
    def _cfg(self, path: Path):
        cfg = _make_cfg(str(path))
        cfg["safety"]["enable_singleton_lock"] = True
        return cfg

    def _count(self, path: Path, table: str) -> int:
        db = db_mod.Database(str(path))
        try:
            return db.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        finally:
            db.close()

    def test_readonly_database_rejects_writes_and_replays_stored_oi(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "stored.db"
        db = db_mod.Database(str(path))
        start, end = 1_700_000_000, 1_700_000_060
        db.upsert_metric_1m({
            "minute_ts": start, "oi_usdt_btc": 100.0, "usdt_funding_pct": 0.01,
            "global_ls_usdt": 1.2, "coinbase_premium_cg_pct": 0.02, "usdt_close": 60_000.0,
        })
        db.upsert_metric_1m({"minute_ts": end, "oi_usdt_btc": 110.0, "usdt_close": 60_100.0})
        db.close()
        missing = Path(tmp.name) / "missing.db"
        with self.assertRaises(FileNotFoundError):
            db_mod.Database(str(missing), readonly=True)
        self.assertFalse(missing.exists())
        ro = db_mod.Database(str(path), readonly=True)
        self.addCleanup(ro.close)
        with self.assertRaises(sqlite3.OperationalError):
            ro.upsert_metric_1m({"minute_ts": end + 60, "oi_usdt_btc": 1.0})
        state = col.MarketState()
        az.hydrate_state_from_metrics(state, ro, start, end)
        delta = state.compare_contract_oi(start, end)
        self.assertAlmostEqual(delta["change_pct"], 10.0)
        self.assertEqual(state.quotes_at(end)["usdt_funding_pct"], 0.01)

    def test_running_service_blocks_exchange_warmup(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "live.db"
        cfg = self._cfg(path)
        db = db_mod.Database(str(path))
        now = int(time.time()) // 60 * 60
        db.upsert_metric_1m({"minute_ts": now - 120, "spot_delta_usd": 10.0, "perp_delta_usd": -5.0, "usdt_close": 60_000.0})
        db.upsert_metric_1m({"minute_ts": now - 60, "spot_delta_usd": 12.0, "perp_delta_usd": -4.0, "usdt_close": 60_010.0})
        db.close()
        metrics_before = self._count(path, "btc_metrics_1m")
        feeds_before = self._count(path, "feed_intervals")
        script = (
            "import sys, time\n"
            "from pathlib import Path\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "import btctrace as bt\n"
            "handle = bt._acquire_singleton_lock(Path(sys.argv[2]))\n"
            "print('held', flush=True)\n"
            "time.sleep(20)\n"
            "bt._release_singleton_lock(handle)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-B", "-c", script, str(ROOT), str(path.with_suffix(".lock"))],
            stdout=subprocess.PIPE, text=True,
        )
        try:
            self.assertEqual(proc.stdout.readline().strip(), "held")
            with mock.patch.object(bt.MarketCollector, "warmup", side_effect=AssertionError("warmup")):
                check_out = io.StringIO()
                night_out = io.StringIO()
                with mock.patch("sys.stdout", check_out):
                    self.assertEqual(bt.cmd_check(cfg), 0)
                with mock.patch("sys.stdout", night_out):
                    self.assertEqual(bt.cmd_night(cfg, 6), 0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            proc.stdout.close()
        self.assertIn("只读取已保存的数据", check_out.getvalue())
        self.assertIn("只读取已保存的数据", night_out.getvalue())
        self.assertIn("风险", check_out.getvalue())
        self.assertIn("复盘", night_out.getvalue())
        self.assertEqual(self._count(path, "btc_metrics_1m"), metrics_before)
        self.assertEqual(self._count(path, "feed_intervals"), feeds_before)

    def test_idle_check_still_warms_up(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "idle.db"
        cfg = self._cfg(path)
        db_mod.Database(str(path)).close()
        with mock.patch.object(
            bt.MarketCollector, "warmup",
            return_value={"klines": 0, "oi_hours": 0, "ls_points": 0, "cb_points": 0, "errors": []},
        ) as warm, mock.patch("sys.stdout", io.StringIO()):
            self.assertEqual(bt.cmd_check(cfg), 0)
            self.assertEqual(bt.cmd_night(cfg, 1), 0)
        self.assertEqual(warm.call_count, 2)


if __name__ == "__main__":
    unittest.main()
