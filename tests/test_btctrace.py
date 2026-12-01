import io
import json
import sys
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
                "v": "15", "V": "10", "q": "900000", "Q": "600000",
            },
        }
        store = col.KlineStore()
        v1, sb1 = col.parse_kline_ws(sp_ws_1, forced_venue="SPOT")
        v2, sb2 = col.parse_kline_ws(sp_ws_2, forced_venue="SPOT")
        store.upsert(v1, sb1)
        store.upsert(v2, sb2)  # same minute_idx -> overwrite in place, not sum!
        flow = store.window_flow(5, now_ts=1700000090.0)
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
        st_a.record_oi_snapshot(now - 900, 80_000.0, 20_000.0, 30_000.0)  # 130,000
        st_a.record_oi_snapshot(now, 79_200.0, 19_800.0, 29_700.0)        # 128,700 (-1.0%)
        with st_a._lock:
            st_a.usdt_basis_pct = -0.08
            st_a.usdt_funding_pct = -0.006
            st_a.global_ls_usdt = 0.95
        for m in range(cur_min - 4, cur_min + 1):
            st_a.klines.upsert("SPOT", col.Bar1m(m, 60100, 60200, 60000, 60150, 4_000_000.0, 3_250_000.0, 2_500_000.0 / 5.0))
        ev_a = {
            "started_at": now - 20, "total_usd": 1_200_000.0, "long_usd": 1_150_000.0,
            "short_usd": 50_000.0, "coinm_usd": 250_000.0, "active_seconds": 10, "dominant_side": "LONG",
        }
        res_a = az.evaluate_exhaustion(ev_a, st_a, self.cfg, ref_oi_btc=130_000.0, now_ts=now)
        self.assertGreaterEqual(res_a["score"], 65.0)
        self.assertEqual(res_a["verdict"], "reversal_watch")
        self.assertFalse(res_a["trend_warning"])

        # Scenario B: Falling Knife (OI increases +0.4%, Spot dumping)
        st_b = col.MarketState()
        st_b.record_oi_snapshot(now - 900, 80_000.0, 20_000.0, 30_000.0)  # 130,000
        st_b.record_oi_snapshot(now, 80_350.0, 20_050.0, 30_120.0)        # 130,520 (+0.4%)
        with st_b._lock:
            st_b.usdt_basis_pct = 0.02
            st_b.usdt_funding_pct = 0.015
            st_b.global_ls_usdt = 2.6
        for m in range(cur_min - 4, cur_min + 1):
            st_b.klines.upsert("SPOT", col.Bar1m(m, 60500, 60550, 59900, 59950, 4_000_000.0, 1_400_000.0, -1_200_000.0))
        ev_b = {
            "started_at": now - 20, "total_usd": 1_200_000.0, "long_usd": 1_150_000.0,
            "short_usd": 50_000.0, "coinm_usd": 100_000.0, "active_seconds": 9, "dominant_side": "LONG",
        }
        res_b = az.evaluate_exhaustion(ev_b, st_b, self.cfg, ref_oi_btc=130_000.0, now_ts=now)
        self.assertTrue(res_b["trend_warning"])
        self.assertTrue(res_b["spot_dump_warning"])
        self.assertEqual(res_b["verdict"], "trend_danger")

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
            }
            fq3 = az.evaluate_flush_quality({"oi_change_pct": -0.10, "trend_warning": False}, close_true)
            self.assertEqual(fq3["tag"], "true_flush")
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

    def test_bedtime_checkup_high_tree_risk(self) -> None:
        now = _ts_utc8(2026, 11, 25, 1, 0)
        st = col.MarketState()
        cur_hr = int(now // 3600)
        # Seed 168h OI ranging 100k..125k, then jump to 132k (99th percentile)
        pts = [(cur_hr - i, 60_000.0 + (i % 10) * 1500.0, 15_000.0, 25_000.0) for i in range(168, 1, -1)]
        st.seed_oi_hourly(pts)
        st.record_oi_snapshot(now - 4 * 3600, 77_000.0, 19_000.0, 28_000.0)  # 124k
        st.record_oi_snapshot(now, 83_000.0, 20_000.0, 29_000.0)             # 132k (+6.45% in 4h)
        with st._lock:
            st.global_ls_usdt = 2.8
            st.top_ls_usdt = 1.4
            st.usdt_funding_pct = 0.032
            st.usdt_basis_pct = 0.09

        cur_min = int(now // 60)
        for m in range(cur_min - 239, cur_min + 1):
            st.klines.upsert("SPOT", col.Bar1m(m, 62000, 62050, 61950, 62010, 1_000_000.0, 440_000.0, -120_000.0))
            st.klines.upsert("USDT", col.Bar1m(m, 62000, 62060, 61960, 62040, 2_000_000.0, 1_100_000.0, 200_000.0))

        rep = az.build_bedtime_checkup(st, self.db, self.cfg, now_ts=now)
        self.assertGreaterEqual(rep["fragility_score"], 68.0)
        self.assertEqual(rep["risk_level"], "high")
        self.assertIn("高危", rep["badge"])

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
        # 14:00 UTC+8 -> daytime min $1.5M
        t_day = _ts_utc8(2026, 11, 25, 14, 0)
        # 03:00 UTC+8 -> night mode min $4.5M (3.0x)
        t_night = _ts_utc8(2026, 11, 25, 3, 0)

        self.det.on_liq(col.Liq(t_night, t_night, "BTCUSDT", "USDT", "LONG", 60000.0, 25.0, 1_500_000.0))
        self.det.tick(t_night)
        self.assertIsNone(self.det.event)  # $1.5M < $4.5M at night

        # Clear window by advancing 120s into daytime
        self.det.tick(t_day)
        self.assertEqual(self.det.window.total, 0.0)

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
        self.assertEqual(sched.check_due(self.det, t_0105), ["bedtime"])
        # Second check same day does not re-fire
        self.assertEqual(sched.check_due(self.det, t_0105 + 60), [])
        # Reloading scheduler from DB remembers it fired
        sched2 = bt.DailyScheduler(self.db)
        self.assertEqual(sched2.check_due(self.det, t_0105 + 120), [])

        t_0702 = _ts_utc8(2026, 11, 25, 7, 2)
        self.assertEqual(sched2.check_due(self.det, t_0702), ["morning"])
        self.assertEqual(sched2.check_due(self.det, t_0702 + 60), [])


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
        self.assertIn("挂树风险", chk)
        self.assertIn("风险分", tg._plain(chk))

        ngt = tg.handle_telegram_command(self.det, "/night 8", "123", now=now)
        self.assertIn("8h", ngt)
        self.assertIn("拆对冲", tg._plain(ngt))

        ev_msg = tg.handle_telegram_command(self.det, "/events", "123", now=now)
        self.assertIn("暂未记录", ev_msg)

        set_msg = tg.handle_telegram_command(
            self.det,
            "/set usd 300k night_mult 2.5x bedtime 01:15 sleep 01:30-07:30",
            "123",
            now=now,
        )
        self.assertIn("参数已更新", set_msg)
        self.assertEqual(self.det.min_total, 300_000.0)
        self.assertEqual(self.det.night_mult, 2.5)
        self.assertEqual(self.det.bedtime_time, "01:15")
        self.assertEqual(self.det.sleep_window, "01:30-07:30")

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
            text = (ROOT / yml).read_text(encoding="utf-8")
            parsed = cfg_mod._mini_yaml(text)
            self.assertIn("source", parsed)
            self.assertIn("detection", parsed)
            self.assertIn("schedule", parsed)
            loaded = cfg_mod.load_config(str(ROOT / yml))
            self.assertEqual(loaded["schedule"]["bedtime_report_time"], "01:00")
            self.assertEqual(loaded["schedule"]["morning_report_time"], "07:00")

    def test_telegram_deliver_retries_429_after_timeouts(self) -> None:
        notifier = tg.TelegramNotifier("123:ABC", "456", timeout=20.0)
        try:
            class _OkResp:
                def read(self) -> bytes:
                    return b'{"ok":true}'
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
            calls = [TimeoutError("read timed out"), TimeoutError("read timed out"), err_429, _OkResp()]
            sleeps: list[float] = []

            def fake_urlopen(req, timeout=20.0):
                self.assertEqual(timeout, 20.0)
                nxt = calls.pop(0)
                if isinstance(nxt, Exception):
                    raise nxt
                return nxt

            with mock.patch("telegram_bot.urllib.request.urlopen", side_effect=fake_urlopen):
                with mock.patch("telegram_bot.time.sleep", side_effect=lambda s: sleeps.append(s)):
                    ok = notifier.deliver("hello")

            self.assertTrue(ok)
            self.assertEqual(sleeps, [1, 2, 33.0])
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
                st.klines.upsert("SPOT", col.Bar1m(m, 60_000, 60_100, 59_950, 60_000, 2_000_000, 1_300_000, 600_000))
                st.klines.upsert("USDT", col.Bar1m(m, 59_950, 60_050, 59_900, 59_950, 4_000_000, 1_500_000, -1_000_000))

                for liq in (
                    col.Liq(t0 + 1, t0 + 1, "BTCUSDT", "USDT", "LONG", 60_000, 10.0, 600_000, exchange="binance"),
                    col.Liq(t0 + 2, t0 + 2, "BTCUSD_PERP", "COINM", "LONG", 59_995, 5.0, 300_000, exchange="binance"),
                    col.Liq(t0 + 3, t0 + 3, "BTCUSDT", "USDT", "LONG", 59_980, 10.0, 600_000, exchange="bybit"),
                    col.Liq(t0 + 4, t0 + 4, "BTC-USDT-SWAP", "USDT", "LONG", 59_990, 8.0, 480_000, exchange="okx"),
                ):
                    det.on_liq(liq)
                det.tick(t0 + 5.0)
                self.assertIsNotNone(det.event)
                res = det.event.analysis
                self.assertEqual(res["n_exchanges"], 3)
                self.assertEqual(res["resonance_tag"], "🌐 三所共振")
                self.assertGreaterEqual(res["score"], 65.0)

                status_txt = tg.msg_status(det, st, now=now)
                self.assertIn("三所总 OI", status_txt)
                self.assertIn("CB溢价", status_txt)
                self.assertIn("安全护盾", status_txt)
                open_txt = tg.msg_event_open(det.event, det.window_s)
                self.assertIn("分所爆仓", open_txt)
                self.assertIn("三所共振", open_txt)
                self.assertIn("参考磁力带", open_txt)
                self.assertIn("前兆", open_txt)
                self.assertIn("precursor", res)
                self.assertIn("magnets", res)
            finally:
                det.shutdown()
                db.close()


if __name__ == "__main__":
    unittest.main()
