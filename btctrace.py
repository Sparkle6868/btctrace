#!/usr/bin/env python3
"""btctrace - BTC 专属合约强平脉冲、接针衰竭度与过夜风控雷达。

用法：
  python btctrace.py                       # 实时监控 BTC 现货 + U本位 + 币本位
  python btctrace.py --probe               # 探测全部 WS 握手与公开 REST 端点
  python btctrace.py --check               # 立即执行一次睡前「挂树风险体检」
  python btctrace.py --night [6]           # 立即生成近 N 小时夜间复盘与拆对冲指南
  python btctrace.py --simulate            # 离线合成演示完整脉冲报警流程
  python btctrace.py --list-events         # 列出已记录的强平事件
  python btctrace.py --replay latest       # 离线重播事件详情
  python btctrace.py --test-telegram       # 验证 Telegram Bot 配置
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import argparse
import asyncio
import json
import logging
import math
import os
import random
import signal
import sqlite3
import sys
import time
from pathlib import Path

from analyzer import (
    BtcPulseDetector,
    build_bedtime_checkup,
    build_morning_report,
    compute_price_cluster,
    event_retest_label,
    hydrate_state_from_metrics,
)
from collector import Bar1m, Liq, MarketCollector, MarketState
from config import fmt_net_usd, fmt_usd, load_config, local_dt, parse_hhmm
from database import Database
from telegram_bot import (
    TelegramCommandPoller,
    _plain,
    allow_start_notify,
    get_process_stats,
    handle_telegram_command,
    make_command_poller,
    make_notifier,
    msg_bedtime_checkup,
    msg_morning_report,
    command_verb,
    msg_interrupted,
    msg_paused_hint,
    msg_restart_ack,
    msg_safety_alert,
    msg_start,
    msg_start_held,
)

log = logging.getLogger("btctrace")


def _acquire_singleton_lock(lock_path: str | Path):
    """获取跨平台单实例文件锁，防止意外多开导致共享公网 IP 触发交易所限流。"""
    p = Path(lock_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    f = open(p, "a+", encoding="utf-8")
    try:
        try:
            import fcntl

            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except ImportError:
            import msvcrt

            f.seek(0)
            if not f.read(1):
                f.write(" ")
                f.flush()
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError as exc:
        try:
            f.close()
        except Exception:
            pass
        raise RuntimeError(f"Another BTCTrace instance is already running (lock: {p})") from exc

    try:
        f.seek(0)
        f.truncate(0)
        f.write(f"{os.getpid()}\n")
        f.flush()
    except OSError:
        pass
    return f


def _service_lock_path(cfg: dict) -> Path | None:
    if not cfg.get("safety", {}).get("enable_singleton_lock", True):
        return None
    raw = str(cfg["storage"]["path"])
    if raw == ":memory:":
        return None
    return Path(raw).with_suffix(".lock")


def service_is_running(cfg: dict) -> bool:
    """True when the live service already holds the singleton lock."""
    lock_path = _service_lock_path(cfg)
    if lock_path is None:
        return False
    try:
        handle = _acquire_singleton_lock(lock_path)
    except RuntimeError:
        return True
    _release_singleton_lock(handle)
    return False


def _release_singleton_lock(f) -> None:
    if f is None:
        return
    try:
        try:
            import fcntl

            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except ImportError:
            import msvcrt

            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
    except OSError:
        pass
    try:
        f.close()
    except OSError:
        pass


# --------------------------------------------------------------------------
# 连续启动限制：崩溃重启不能每 5 秒重新暖机
# --------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class StartAdmission:
    allowed: bool
    recent: int
    window_s: float


def _start_limit(cfg: dict) -> tuple[int, float]:
    safety = cfg.get("safety") or {}
    try:
        count = int(safety.get("start_limit_count", 3))
        window = float(safety.get("start_limit_window_seconds", 600))
    except (TypeError, ValueError):
        return 3, 600.0
    return count, window


def admit_service_start(db: Database, *, now: float, limit: int, window_s: float) -> StartAdmission:
    """Record this process start. Too many recent starts must not contact exchanges."""
    if limit <= 0 or window_s <= 0:
        return StartAdmission(True, 0, window_s)
    raw = db.get_settings().get("service.starts", "[]")
    try:
        parsed = json.loads(raw)
        history = [float(item) for item in parsed if isinstance(item, (int, float)) and math.isfinite(float(item))]
    except (TypeError, ValueError, json.JSONDecodeError):
        history = []
        log.warning("ignoring unreadable service start history")
    history = [ts for ts in history if now - window_s < ts <= now]
    if len(history) >= limit:
        return StartAdmission(False, len(history), window_s)
    history.append(now)
    db.set_settings({"service.starts": json.dumps(history)})
    return StartAdmission(True, len(history), window_s)


def clear_service_starts(db: Database) -> None:
    db.delete_settings(keys=["service.starts"])


async def _send_and_wait(notifier, text: str) -> str:
    try:
        outcome = await asyncio.wait_for(
            asyncio.wrap_future(notifier.send(text)),
            timeout=float(notifier.timeout) + 5,
        )
    except Exception:
        log.warning("telegram notice was not confirmed")
        return "unknown"
    return outcome if isinstance(outcome, str) else "unknown"


def request_service_restart(db: Database, loop, stop: asyncio.Event, notifier) -> None:
    """Clear the start limit and ask the supervisor to launch a fresh process."""
    clear_service_starts(db)
    if notifier is not None:
        try:
            notifier.send(msg_restart_ack())
        except Exception:
            log.exception("failed to send restart acknowledgement")
    try:
        loop.call_soon_threadsafe(stop.set)
    except RuntimeError:
        stop.set()


async def _wait_for_shutdown(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    await stop.wait()


# --------------------------------------------------------------------------
# 每日定时推送调度器（默认 UTC+8 01:00 睡前体检 & 07:00 晨间复盘）
# --------------------------------------------------------------------------
class DailyScheduler:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.retry_at: dict[tuple[str, str], float] = {}

    @staticmethod
    def _due_slot_date(now_ts: float, hhmm_str: str, tz_offset: float, last_date: str) -> str | None:
        try:
            parsed = parse_hhmm(hhmm_str)
        except ValueError:
            return None
        if parsed is None:
            return None
        th, tm = parsed
        dt = local_dt(now_ts, tz_offset)
        cur_m = dt.hour * 60 + dt.minute
        target_m = th * 60 + tm
        diff = (cur_m - target_m) % 1440
        if diff >= 20:
            return None
        slot_dt = local_dt(now_ts - diff * 60.0, tz_offset)
        slot_date = slot_dt.strftime("%Y-%m-%d")
        if slot_date == last_date:
            return None
        return slot_date

    def check_due(self, det: BtcPulseDetector, now_ts: float | None = None) -> list[tuple[str, str]]:
        now = time.time() if now_ts is None else now_ts
        saved = self.db.get_settings(prefix="scheduler.")
        due = []
        for slot, clock in (("bedtime", det.bedtime_time), ("morning", det.morning_time)):
            date = self._due_slot_date(now, clock, det.tz_offset, saved.get(f"scheduler.last_{slot}_date", ""))
            if date is None or now < self.retry_at.get((slot, date), 0):
                continue
            state = saved.get(f"scheduler.delivery.{slot}")
            if state not in (f"{date} sending", f"{date} unknown", f"{date} sent"):
                due.append((slot, date))
        return due

    def finish(self, slot: str, date: str, outcome: str, now: float) -> None:
        items = {f"scheduler.delivery.{slot}": f"{date} {outcome}"}
        if outcome == "sent":
            items[f"scheduler.last_{slot}_date"] = date
        self.db.set_settings(items)
        self.retry_at = {k: v for k, v in self.retry_at.items() if v > now}
        if outcome in ("failed", "disabled"):
            self.retry_at[(slot, date)] = now + 60

    def _build_report(self, det, collector, slot):
        collector.poll_fast(5.0)
        collector.poll_ls()
        ts = time.time()
        if slot == "bedtime":
            report = build_bedtime_checkup(det.state, self.db, det.cfg, now_ts=ts)
            return msg_bedtime_checkup(report, tz_offset_hours=det.tz_offset, is_auto=True)
        report = build_morning_report(det.state, self.db, det.cfg, hours=det.lookback_hours, now_ts=ts)
        return msg_morning_report(report, tz_offset_hours=det.tz_offset, is_auto=True)

    async def process_due(self, det, collector, notifier, now: float) -> None:
        for slot, date in self.check_due(det, now):
            if notifier is None:
                self.finish(slot, date, "disabled", now)
                continue
            try:
                text = await asyncio.to_thread(self._build_report, det, collector, slot)
            except Exception:
                log.exception("could not build %s report", slot)
                self.finish(slot, date, "failed", now)
                continue
            if not self.db.claim_report(slot, date):
                continue
            # A crash after this claim leaves an uncertain delivery, never a sent marker.
            outcome = await asyncio.wrap_future(notifier.send(text))
            self.finish(slot, date, outcome, now)
            log.info("scheduled %s report %s: %s", slot, date, outcome)

    async def poll(self, det, collector, notifier) -> None:
        while True:
            try:
                await self.process_due(det, collector, notifier, time.time())
            except Exception:
                log.exception("scheduled report cycle failed")
            await asyncio.sleep(15)


# --------------------------------------------------------------------------
# 离线模拟器
# --------------------------------------------------------------------------
def _seed_simulation_state(state: MarketState, now: float) -> None:
    cur_hr = int(now // 3600)
    oi_pts: list[tuple[int, float, float, float]] = []
    for i in range(168, 0, -1):
        hr = cur_hr - i
        base = 248_000.0 + (i % 17) * 900.0
        if i <= 2:
            oi_bn, oi_bb, oi_ox = 136_500.0, 72_000.0, 56_000.0
        else:
            oi_bn, oi_bb, oi_ox = base * 0.55, base * 0.27, base * 0.18
        oi_pts.append((hr, oi_bn, oi_bb, oi_ox))
    state.seed_oi_hourly(oi_pts, by_exchange=True)
    # 15m 前 264,500 BTC -> 当前 261,400 BTC (三所同步去杠杆 -1.17%)
    state.record_oi_snapshot(
        now - 900.0,
        84_000.0,
        22_500.0,
        30_000.0,
        oi_bybit_usdt=52_000.0,
        oi_bybit_coinm=20_000.0,
        oi_okx_usdt=41_000.0,
        oi_okx_coinm=15_000.0,
    )
    state.record_oi_snapshot(
        now,
        83_100.0,
        22_200.0,
        29_700.0,
        oi_bybit_usdt=51_400.0,
        oi_bybit_coinm=19_700.0,
        oi_okx_usdt=40_500.0,
        oi_okx_coinm=14_800.0,
    )

    with state._lock:
        state.usdt_mark = 60_150.0
        state.usdt_index = 60_200.0
        state.usdt_basis_pct = -0.083
        state.coinm_mark = 60_140.0
        state.coinm_index = 60_200.0
        state.coinm_basis_pct = -0.100
        state.usdt_funding_pct = -0.008
        state.coinm_funding_pct = -0.010
        state.bybit_funding_pct = -0.006
        state.okx_funding_pct = -0.007
        state.global_ls_usdt = 0.92
        state.top_ls_usdt = 1.65

    for field in ("global_ls_usdt", "top_ls_usdt", "bybit_funding_pct", "okx_funding_pct"):
        state.record_field(field, getattr(state, field), now, now)
    premium = state.record_cb_premium(now, 60_208.0, 60_180.0)
    state.record_quotes(now, {"usdt_basis_pct": state.usdt_basis_pct,
                              "usdt_funding_pct": state.usdt_funding_pct,
                              "coinbase_premium_pct": premium})

    cur_min = int(now // 60)
    for offset in range(-10, 2):
        idx = cur_min + offset
        # 现货在急跌后最近 5 分钟持续净买入抄底
        spot_delta = 520_000.0 if offset >= -4 else -150_000.0
        spot_vol = 3_500_000.0
        spot_buy = (spot_vol + spot_delta) / 2.0
        state.klines.upsert("SPOT", Bar1m(idx, 60_300.0, 60_350.0, 60_080.0, 60_180.0, spot_vol, spot_buy, spot_delta))
        perp_delta = -800_000.0
        perp_vol = 9_000_000.0
        perp_buy = (perp_vol + perp_delta) / 2.0
        state.klines.upsert("USDT", Bar1m(idx, 60_280.0, 60_320.0, 60_050.0, 60_150.0, perp_vol, perp_buy, perp_delta))


async def simulate_feed(det: BtcPulseDetector, state: MarketState, stop: asyncio.Event) -> None:
    now0 = time.time()
    _seed_simulation_state(state, now0)
    t0 = time.time()
    log.info("[simulate] 3s 平静期 -> 9s 三所共振 BTC 多头杠杆出清插针 -> 18s 平息期，请观察 OPEN/CLOSED 日志")
    try:
        while time.time() - t0 < 30:
            el = time.time() - t0
            burst = 3 <= el < 12
            if burst:
                # 同步模拟 Binance / Bybit / OKX 多所共振强平，密集分布在 $60,110~$60,230
                for sym, mkt, ex, usd_rng in (
                    ("BTCUSDT", "USDT", "binance", (75_000, 145_000)),
                    ("BTCUSDC", "USDC", "binance", (35_000, 80_000)),
                    ("BTCUSD_PERP", "COINM", "binance", (35_000, 80_000)),
                    ("BTCUSDT", "USDT", "bybit", (65_000, 130_000)),
                    ("BTC-USDT-SWAP", "USDT", "okx", (55_000, 115_000)),
                ):
                    usd = random.uniform(*usd_rng)
                    price = random.uniform(60_110.0, 60_230.0)
                    now = time.time()
                    det.on_liq(Liq(now, now, sym, mkt, "LONG", price, usd / price, usd, exchange=ex))
            elif el < 3:
                now = time.time()
                det.on_liq(Liq(now, now, "BTCUSDT", "USDT", "LONG", 60_520.0, 0.15, 9_000.0, exchange="binance"))
            await asyncio.sleep(1.0)
    finally:
        stop.set()


# --------------------------------------------------------------------------
# 主运行循环
# --------------------------------------------------------------------------
async def ticker(
    det: BtcPulseDetector,
    db: Database,
    collector: MarketCollector,
    retention_days: float,
) -> None:
    last_purge = 0.0
    last_beat = time.time()
    previous_tick = time.monotonic()
    intervals = deque(maxlen=300)
    durations = deque(maxlen=300)

    while True:
        await asyncio.sleep(1.0)
        now = time.time()
        started = time.monotonic()
        intervals.append(started - previous_tick)
        previous_tick = started
        det.tick(now)
        durations.append(time.monotonic() - started)

        if now - last_beat >= 60:
            last_beat = now
            pstats = get_process_stats()
            saf = collector.safety_summary(now)
            view = det.state.oi_view(now)
            oi = view["total"]
            premium = det.state.quotes_at(now).get("coinbase_premium_pct")
            timing = []
            for samples in (intervals, durations):
                ordered = sorted(samples)
                timing.extend(ordered[math.ceil(p * len(ordered)) - 1] for p in (0.95, 0.99))
            log.info(
                "heartbeat: liqs=%d  excluded=%s  window=%s (%ds active)  oi=%s (%d legs) cb=%s  safety=%s(trips=%d)  cpu=%.1f%%  mem=%.1fMB  event=%s",
                det.msg_count,
                ",".join(f"{exchange}/{issue}:{count}" for (exchange, issue), count in sorted(det.rejected_liqs.items())) or "0",
                fmt_usd(det.window.total),
                det.window.active_seconds,
                f"{oi:.0f} BTC" if oi is not None else "missing",
                len(view["legs"]), f"{premium:.3f}%" if premium is not None else "missing",
                saf["status"],
                saf["total_trips"],
                pstats["cpu_pct"] or 0.0,
                pstats["rss_mb"] or 0.0,
                det.event.id if det.event else "-",
            )
            log.info("tick interval p95/p99=%.3f/%.3fs duration=%.3f/%.3fs pending_rows=%d "
                     "flush=%.3fs poll_fast=%.3fs okx_parse=%s", *timing, len(det.pending_liqs),
                     det.last_flush_seconds, collector.last_fast_seconds, dict(det.state.okx_parse_issues))
        if now - last_purge >= 3600:
            last_purge = now
            try:
                db.purge(retention_days)
            except Exception:
                log.exception("purge failed")


async def supervise(tasks: list[asyncio.Task], stop: asyncio.Event) -> None:
    stopping = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait([stopping, *tasks], return_when=asyncio.FIRST_COMPLETED)
        for task in tasks:
            if task in done:
                task.result()  # Propagate the original failure to the process entry point.
                if not stop.is_set():
                    raise RuntimeError(f"service task returned unexpectedly: {task.get_coro().__qualname__}")
    finally:
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)


async def run(cfg: dict, simulate: bool) -> None:
    db = Database(cfg["storage"]["path"])
    notifier = None
    det = None
    poller: TelegramCommandPoller | None = None
    tasks: list[asyncio.Task] = []
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    try:
        stale = db.recover_open_events()
        if stale:
            log.warning("marked %d unfinished event(s) from previous run as interrupted", stale)
        if not simulate and os.environ.get("BTCTRACE_MANUAL_START") == "1":
            clear_service_starts(db)
            log.info("manual start cleared the previous start limit")

        notifier = make_notifier(cfg)
        interrupt_sent = False
        if stale and notifier is not None:
            interrupt_sent = (await _send_and_wait(notifier, msg_interrupted(stale))) == "sent"

        if not simulate:
            limit, window = _start_limit(cfg)
            admission = admit_service_start(db, now=time.time(), limit=limit, window_s=window)
            if not admission.allowed:
                log.error(
                    "start limit reached: %d starts in %.0fs; holding without exchange connections",
                    admission.recent,
                    admission.window_s,
                )
                commands = bool(cfg.get("telegram", {}).get("commands_enabled", True))
                if notifier is not None:
                    await _send_and_wait(
                        notifier,
                        msg_start_held(admission.recent, admission.window_s, commands=commands),
                    )
                if notifier is not None and commands:
                    def _paused_command(text: str, cid: str, uid: str | None) -> None:
                        if command_verb(text) == "/restart":
                            log.warning("telegram /restart accepted while exchanges are paused")
                            request_service_restart(db, loop, stop, notifier)
                            return
                        try:
                            notifier.send(msg_paused_hint())
                        except Exception:
                            log.exception("failed to reply while paused")

                    try:
                        poller = make_command_poller(cfg, notifier, _paused_command)
                        if poller:
                            poller.start()
                    except Exception:
                        log.exception("paused telegram listener failed")
                await _wait_for_shutdown(stop)
                clear_service_starts(db)
                log.warning("paused process is exiting; the next start may contact exchanges")
                return

        state = MarketState()

        def _on_circuit_trip(ex_name: str, pause_s: float, reason: str) -> None:
            if notifier:
                try:
                    notifier.send(msg_safety_alert(ex_name, pause_s, reason))
                except Exception:
                    log.exception("failed to send circuit-trip safety alert")

        collector = MarketCollector(cfg, state, on_circuit_trip=None if simulate else _on_circuit_trip)
        base_cfg = {section: dict(cfg[section]) for section in ("detection", "schedule", "scoring")}
        det = BtcPulseDetector(
            cfg,
            db,
            state,
            notifier=notifier,
            collector=None if simulate else collector,
            base_cfg=base_cfg,
        )
        if not simulate:
            loaded = det.load_persisted_params()
            if loaded:
                log.info("loaded persisted param overrides from db: %s", ", ".join(loaded))

        warmup_summary = None
        if not simulate:
            loop = asyncio.get_running_loop()
            log.info("warming up multi-exchange 1m klines, 7d OI (Binance/Bybit/OKX), Coinbase premium, and L/S ratios...")
            warmup_summary = await loop.run_in_executor(None, collector.warmup, db, 8)
            total = state.oi_view(time.time())["total"]
            oi_disp = f"{total:.0f} BTC" if total is not None else "missing"
            log.info(
                "warmup complete: %d kline bars, %d OI hours, %d CB points, %d L/S points, global_oi=%s (errors=%d)",
                warmup_summary["klines"],
                warmup_summary["oi_hours"],
                warmup_summary.get("cb_points", 0),
                warmup_summary["ls_points"],
                oi_disp,
                len(warmup_summary["errors"]),
            )
            if warmup_summary["errors"]:
                log.warning("warmup partial errors: %s", "; ".join(warmup_summary["errors"][:4]))

        db.recover_report_deliveries()
        db.recover_event_notices()
        scheduler = DailyScheduler(db)
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except (NotImplementedError, RuntimeError):
                pass

        poller: TelegramCommandPoller | None = None
        if not simulate:
            def _handle_tg_command(text: str, cid: str, uid: str | None) -> None:
                if stop.is_set() or notifier is None:
                    return
                try:
                    reply = handle_telegram_command(
                        det, text, cid, bot_username=poller.bot_username if poller else None
                    )
                    if reply:
                        notifier.send(reply)
                except Exception:
                    log.exception("failed to handle telegram command")

            def _dispatch_tg_command(text: str, cid: str, uid: str | None) -> None:
                if stop.is_set() or loop.is_closed():
                    return
                if command_verb(text) == "/restart":
                    log.warning("telegram /restart accepted")
                    request_service_restart(db, loop, stop, notifier)
                    return
                # 在 poller 后台线程里按需刷新一次实时 OI/基差，再把计算与回复投递到事件循环
                head = text.strip().split(None, 1)[0].partition("@")[0].lower()
                if head in ("/check", "/bedtime", "/risk", "/night", "/morning", "/overnight", "/status"):
                    try:
                        collector.poll_fast(min_gap=15.0)
                        if head in ("/check", "/bedtime", "/risk", "/night", "/morning", "/overnight"):
                            collector.poll_ls()
                    except Exception:
                        log.debug("on-demand command poll failed")
                try:
                    loop.call_soon_threadsafe(_handle_tg_command, text, cid, uid)
                except RuntimeError:
                    pass

            poller = make_command_poller(cfg, notifier, _dispatch_tg_command)
            if poller:
                poller.start()

        d = cfg["detection"]
        sch = cfg["schedule"]
        log.info(
            "BTCTrace started | threshold=%s density=%ss | bedtime=%s morning=%s | db=%s | tg=%s",
            fmt_usd(float(d["min_total_usd"])),
            d["min_active_seconds"],
            sch["bedtime_report_time"],
            sch["morning_report_time"],
            db.path,
            "on" if notifier else "off",
        )

        def _on_ws_ready() -> None:
            tg_cfg = cfg["telegram"]
            if not (notifier and tg_cfg.get("notify_on_start", True)):
                return
            cooldown = float(tg_cfg.get("start_cooldown_seconds", 180))
            if not allow_start_notify(db.path, cooldown):
                log.warning("startup telegram notification suppressed (rate limit within %.0fs)", cooldown)
                return
            notifier.send(
                msg_start(
                    cfg,
                    stale=0 if interrupt_sent else stale,
                    overridden=det.overrides,
                    commands_enabled=poller is not None,
                    warmup=warmup_summary,
                )
            )

        tasks = [
            asyncio.create_task(
                ticker(
                    det,
                    db,
                    collector,
                    float(cfg["storage"]["retention_days"]),
                )
            )
        ]
        if simulate:
            tasks.append(asyncio.create_task(simulate_feed(det, state, stop)))
        else:
            src = cfg["source"]
            tasks.append(
                asyncio.create_task(
                    collector.ws_stream_loop(
                        "fstream", src["fstream_ws_url"], None, det.on_liq, on_first_connect=_on_ws_ready
                    )
                )
            )
            tasks.append(
                asyncio.create_task(
                    collector.ws_stream_loop("dstream", src["dstream_ws_url"], "COINM", det.on_liq)
                )
            )
            tasks.append(
                asyncio.create_task(
                    collector.ws_stream_loop("spot", src["spot_ws_url"], "SPOT", det.on_liq)
                )
            )
            if src.get("bybit_enabled", True):
                tasks.append(
                    asyncio.create_task(
                        collector.ws_bybit_loop(
                            "bybit_lin", src["bybit_linear_ws_url"], "allLiquidation.BTCUSDT", det.on_liq
                        )
                    )
                )
                tasks.append(
                    asyncio.create_task(
                        collector.ws_bybit_loop(
                            "bybit_inv", src["bybit_inverse_ws_url"], "allLiquidation.BTCUSD", det.on_liq
                        )
                    )
                )
            if src.get("okx_enabled", True):
                tasks.append(
                    asyncio.create_task(
                        collector.ws_okx_loop("okx", src["okx_ws_url"], det.on_liq)
                    )
                )
            if src.get("trade_flow_enabled", True):
                for name, url_key, venue in (("trade_spot", "spot_trade_ws_url", "SPOT"),
                                             ("trade_perp", "perp_trade_ws_url", "USDT")):
                    tasks.append(asyncio.create_task(
                        collector.ws_stream_loop(name, src[url_key], venue, det.on_liq)
                    ))
            tasks.append(asyncio.create_task(collector.rest_poll_loop(db)))
            tasks.append(asyncio.create_task(scheduler.poll(det, collector, notifier)))
            tasks.append(asyncio.create_task(det.recover_retest_loop()))

        await supervise(tasks, stop)
    finally:
        stop.set()
        if poller:
            poller.close()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        # A cancelled report await can leave its synchronous DB reader running.
        await loop.shutdown_default_executor()
        try:
            if det is not None:
                det.shutdown()
        finally:
            if notifier:
                notifier.close()
            db.close()
        log.info("shutdown complete")


# --------------------------------------------------------------------------
# CLI 子命令：--probe / --check / --night / --list-events / --replay / --test-telegram
# --------------------------------------------------------------------------
def cmd_probe(cfg: dict) -> int:
    state = MarketState()
    collector = MarketCollector(cfg, state)
    print("Probing Binance/Bybit/OKX/Coinbase BTC WS handshakes & public REST endpoints...")
    res = collector.probe()
    print("\n── WebSocket Handshakes ──")
    for name, info in res["ws"].items():
        mark = "✅" if info["ok"] else "❌"
        detail = info.get("status") or info.get("error")
        print(f"  {mark} {name:<10} {detail}")
    print("\n── Public REST Endpoints ──")
    for name, info in res["rest"].items():
        mark = "✅" if info["ok"] else "❌"
        detail = info.get("sample_type") or info.get("error")
        print(f"  {mark} {name:<16} {detail}")
    return 0 if res["ok"] else 1


def _print_stored_report(cfg: dict, kind: str, hours: float | None) -> int:
    print("服务正在运行，本次只读取已保存的数据，不请求交易所。")
    path = str(cfg["storage"]["path"])
    if not Path(path).exists():
        print("还没有已保存的数据库。")
        return 1
    try:
        db = Database(path, readonly=True)
    except (OSError, sqlite3.Error) as exc:
        print(f"无法只读打开数据库: {exc}")
        return 1
    try:
        state = MarketState()
        now = time.time()
        hydrate_state_from_metrics(state, db, now - 7 * 86400, now)
        tz = float(cfg["schedule"]["tz_offset_hours"])
        if kind == "check":
            rep = build_bedtime_checkup(state, db, cfg, now_ts=now)
            print(_plain(msg_bedtime_checkup(rep, tz_offset_hours=tz)))
        else:
            rep = build_morning_report(state, db, cfg, hours=hours, now_ts=now)
            print(_plain(msg_morning_report(rep, tz_offset_hours=tz)))
        return 0
    finally:
        db.close()


def cmd_check(cfg: dict) -> int:
    if service_is_running(cfg):
        return _print_stored_report(cfg, "check", None)
    db = Database(cfg["storage"]["path"])
    try:
        state = MarketState()
        collector = MarketCollector(cfg, state)
        collector.warmup(db=db, hours_kline=5)
        rep = build_bedtime_checkup(state, db, cfg)
        print(_plain(msg_bedtime_checkup(rep, tz_offset_hours=float(cfg["schedule"]["tz_offset_hours"]))))
        return 0
    finally:
        db.close()


def cmd_night(cfg: dict, hours: float | None) -> int:
    h = float(hours if (hours is not None and hours > 0) else cfg["schedule"]["overnight_lookback_hours"])
    if service_is_running(cfg):
        return _print_stored_report(cfg, "night", h)
    db = Database(cfg["storage"]["path"])
    try:
        state = MarketState()
        collector = MarketCollector(cfg, state)
        collector.warmup(db=db, hours_kline=min(16, int(math.ceil(h)) + 1))
        rep = build_morning_report(state, db, cfg, hours=h)
        print(_plain(msg_morning_report(rep, tz_offset_hours=float(cfg["schedule"]["tz_offset_hours"]))))
        return 0
    finally:
        db.close()


def cmd_list_events(cfg: dict) -> None:
    path = cfg["storage"]["path"]
    if not Path(path).exists():
        print(f"database not found: {path}")
        return
    db = Database(path)
    try:
        rows = db.list_events(20)
        if not rows:
            print("no events recorded yet")
            return
        tz_h = float(cfg["schedule"].get("tz_offset_hours", 8.0))
        for r in rows:
            times = (json.loads(r["analysis_json"] or "{}") or {}).get("event_times", {})
            triggered, closed = times.get("trigger_ts"), times.get("close_ts")
            dur = f"trigger-to-close={closed - triggered:.0f}s" if triggered is not None and closed is not None else "trigger-to-close=-"
            t_loc = local_dt(triggered or r["started_at"], tz_h).strftime("%m-%d %H:%M")
            sc = f"{r['exhaustion_score']:4.0f}" if r["exhaustion_score"] is not None else "   -"
            cl = (
                f"${r['cluster_low']:,.0f}~${r['cluster_high']:,.0f}"
                if r["cluster_low"] is not None
                else "-"
            )
            print(
                f"{r['id']} ({t_loc})  {r['status']:<11}  side={r['dominant_side']:<5}  "
                f"total={fmt_usd(r['total_usd'] or 0):>9}  score={sc} ({r['verdict'] or '-'})  cluster={cl}  {dur}"
            )
    finally:
        db.close()


def _ts_full(ts: float, tz_h: float = 8.0) -> str:
    return local_dt(ts, tz_h).strftime("%Y-%m-%d %H:%M:%S") + f".{int(ts % 1 * 1000):03d} (UTC{tz_h:+g})"


def _ts_ms(ts: float, tz_h: float = 8.0) -> str:
    return local_dt(ts, tz_h).strftime("%H:%M:%S") + f".{int(ts % 1 * 1000):03d}"


def cmd_replay(cfg: dict, ref: str, max_rows: int) -> int:
    path = cfg["storage"]["path"]
    if not Path(path).exists():
        print(f"database not found: {path}  (use --db to point at another file)")
        return 1
    db = Database(path)
    try:
        rows = db.find_events(ref)
        if not rows:
            print(f"event '{ref}' not found. Try: python btctrace.py --list-events")
            return 1
        if len(rows) > 1:
            print(f"'{ref}' matches {len(rows)} events, be more specific:")
            for r in rows:
                print(f"  {r['id']}")
            return 1
        ev = rows[0]
        tl = db.get_timeline(ev["id"])
        _print_replay(db, ev, tl, max_rows, cfg)
        return 0
    finally:
        db.close()


def _print_replay(db: Database, ev, tl: list, max_rows: int, cfg: dict) -> None:
    W = 72
    tz_h = float(cfg["schedule"].get("tz_offset_hours", 8.0))
    total = ev["total_usd"] or 0.0
    long_pct = 100.0 * (ev["long_usd"] or 0.0) / total if total else 0.0
    print("═" * W)
    print(" ⚡ BTCTrace REPLAY")
    print("═" * W)
    if not tl:
        print(f" Event : {ev['id']}  [{ev['status']}]")
        print(" (no timeline rows stored)")
        return

    t0, t1 = tl[0]["ts"], tl[-1]["ts"]
    analysis = json.loads(ev["analysis_json"]) if ev["analysis_json"] else {}
    times = (analysis or {}).get("event_times", {})
    triggered, closed = times.get("trigger_ts"), times.get("close_ts")
    print(f" Event        : {ev['id']}  [{ev['status']}]  trigger={ev['trigger_reason'] or '-'}  night={bool(ev['is_night_mode'])}")
    print(f" First exchange timestamp : {_ts_full(t0, tz_h)}")
    if triggered is not None and closed is not None:
        print(f" Trigger to close         : {closed - triggered:.1f}s")
    if times.get("analysis_anchor_ts") is None:
        print(f" Legacy exchange timestamp span : {t1 - t0:.1f}s")
    print(f" Total        : {fmt_usd(total)}  ({ev['n_liquidations']} liqs, {ev['active_seconds']} active secs)")
    print(f" Peak Window  : {fmt_usd(ev['peak_window_usd'] or 0)}  (trigger {fmt_usd(ev['trigger_total_usd'] or 0)})")
    print(f" Long / Short : {long_pct:.0f}% / {100 - long_pct:.0f}%")
    print(f" Markets      : USDT {fmt_usd(ev['usdt_usd'] or 0)} · USDC {fmt_usd(ev['usdc_usd'] or 0)} · COIN-M {fmt_usd(ev['coinm_usd'] or 0)}")
    print(f" Exchanges    : BN {fmt_usd(ev['binance_usd'] or 0)} · BB {fmt_usd(ev['bybit_usd'] or 0)} · OKX {fmt_usd(ev['okx_usd'] or 0)}")

    if ev["price_low"] is not None:
        print(f" Price Range  : ${ev['price_low']:,.0f} ~ ${ev['price_high']:,.0f}  (VWAP ${ev['vwap_price']:,.0f})")
    if ev["cluster_low"] is not None:
        print(f" Liq Cluster  : ${ev['cluster_low']:,.0f} ~ ${ev['cluster_high']:,.0f}  "
              f"({fmt_usd(ev['cluster_usd'] or 0)}, {ev['cluster_share_pct'] or 0:.0f}% of total)")

    if analysis:
        print("\n── Exhaustion Analysis ─────────────────────────────────────────────────")
        print(f" Verdict      : {analysis.get('badge')}  (score {analysis.get('score')}/100)  {analysis.get('resonance_tag') or ''}")
        if analysis.get("rules"):
            print(f" Rules        : v{analysis['rules']['version']}")
        dims = analysis.get("dims") or {}
        print(f" Dimensions   : ΔOI={dims.get('oi')}/35  Flow&Basis={dims.get('flow_basis')}/30  "
              f"Quality={dims.get('liq_quality')}/20  Crowding={dims.get('crowding')}/15")
        oi = analysis.get("oi_evidence")
        if analysis.get("oi_change_btc") is not None:
            print(f" ΔOI          : {analysis['oi_change_btc']:+,.0f} BTC ({analysis['oi_change_pct']:+.2f}%)")
        if oi is not None:
            if oi["markets"]:
                print(f" OI Samples   : {_ts_ms(oi['start_ts'], tz_h)} → {_ts_ms(oi['end_ts'], tz_h)}")
                for market in oi["markets"]:
                    native = ""
                    if market.get("unit"):
                        native = f" · {market['start_native']:,.2f} → {market['end_native']:,.2f} {market['unit']}"
                    print(f"   {market['exchange']:8} {market['symbol']:14} {market['change_pct']:+.2f}%" + native)
            else:
                print(" ΔOI          : 缺少及时、同合约的起止样本")
        open_snap = analysis.get("open_snapshot") or {}
        if open_snap.get("sampled_at") is not None and open_snap["sampled_at"] != analysis.get("sampled_at"):
            print(f" Open Snapshot: {_ts_ms(open_snap['sampled_at'], tz_h)}  {open_snap['badge']}  {open_snap['score']}/100")
        if analysis.get("cb_premium_pct") is not None:
            basis_label = " (CoinGlass 口径)" if analysis.get("cb_premium_basis") else ""
            print(f" CB Premium   : {analysis['cb_premium_pct']:+.3f}%{basis_label}")
        if analysis.get("coinbase_premium_raw_pct") is not None:
            fx = analysis.get("usdt_usd_mid")
            print(f" CB Raw Spread: {analysis['coinbase_premium_raw_pct']:+.3f}% (USD/USDT)"
                  + (f"  USDT/USD {fx:.5f}" if fx is not None else "  USDT/USD 缺样"))
        if analysis.get("perp_spot_basis_pct") is not None:
            print(f" Perp / Spot  : {analysis['perp_spot_basis_pct']:+.3f}%")
        flows = [fmt_net_usd(analysis.get(key)) for key in ("spot_delta_5m", "perp_delta_5m")]
        print(f" 5m CVD       : Spot {flows[0]}  |  Perp {flows[1]}")
        pre = analysis.get("precursor") or {}
        if pre:
            score = f"{pre['score']:.2f}" if pre.get("score") is not None else "不可评估"
            print(f" Precursor    : {score}  {pre.get('label') or ''}  {pre.get('hint') or ''}")
            if pre.get("start_ts") is not None:
                print(f"               {_ts_ms(pre['start_ts'], tz_h)} → {_ts_ms(pre['end_ts'], tz_h)}")
        for candidate in pre.get("candidates", []):
            bits = [f"{name} {candidate[key]:+.3f}%" for name, key in (
                ("Price", "price_pct"), ("OI", "oi_pct"), ("Funding", "funding_pct"),
            ) if candidate.get(key) is not None]
            score = "样本不足" if candidate["score"] is None else f"{candidate['score']:.2f}"
            print(f"   {candidate['exchange']:8} {candidate['symbol']:14} {score}  {' · '.join(bits)}")
        mags = analysis.get("magnets") or {}
        up = mags.get("upper_short") or {}
        lo = mags.get("lower_long") or {}
        if mags:
            if up.get("available"):
                print(f" Magnet Upper : ${up['cluster_low']:,.0f} ~ ${up['cluster_high']:,.0f}  ({fmt_usd(up.get('cluster_usd') or 0)})")
            else:
                print(f" Magnet Upper : {up.get('reason') or 'n/a'}")
            if lo.get("available"):
                print(f" Magnet Lower : ${lo['cluster_low']:,.0f} ~ ${lo['cluster_high']:,.0f}  ({fmt_usd(lo.get('cluster_usd') or 0)})")
            else:
                print(f" Magnet Lower : {lo.get('reason') or 'n/a'}")
        fq = analysis.get("flush_quality") or {}
        if fq.get("badge"):
            print(f" Flush Quality: {fq['badge']}")
            if fq.get("note"):
                print(f"               {fq['note']}")
        print(f" Advice       : {analysis.get('advice')}")

        for key, label in (("first_liquidation_ts", "First Liq"), ("trigger_ts", "Triggered"),
                           ("last_liquidation_ts", "Last Liq"), ("close_ts", "Closed"),
                           ("analysis_anchor_ts", "Analysis anchor")):
            if times.get(key) is not None:
                print(f" {label:13}: {_ts_ms(times[key], tz_h)}")
        spread = analysis.get("spread") or []
        if spread:
            print("\n── Market Spread ───────────────────────────────────────────────────────")
            print(" Exchange  Contract      First event     First received  Delay     Share      Notional")
            for market in spread:
                first = _ts_ms(market["first_ts"], tz_h)
                received = _ts_ms(market["first_arrival"], tz_h)
                print(f" {market['exchange']:9} {market['symbol']:13} {first:15} {received:15} "
                      f"+{market['lead_seconds']:>5.2f}s {market['share']:>7.1%} {fmt_usd(market['usd']):>11}")
        retest = analysis.get("retest")
        if retest:
            label = event_retest_label(retest)
            print(f" Retest       : {label}  {retest.get('market') or retest.get('reason', '')}")
            if retest.get("extreme") is not None:
                print(f"               {retest['cluster_low']:,.2f} ~ {retest['cluster_high']:,.2f}"
                      f"  extreme {retest['extreme']:,.2f} USD")
            if retest.get("result_ts") is not None:
                print(f"               {_ts_ms(retest['result_ts'], tz_h)} · {len(retest.get('bars', []))} bars")
            if retest.get("start_ts") is not None:
                _print_post_close_outcomes(db, retest)

    bin_usd = ((analysis.get("rules") or {}).get("detection") or {}).get(
        "cluster_bin_usd", cfg["detection"].get("cluster_bin_usd", 50.0)
    )
    cluster = compute_price_cluster(tl, float(bin_usd))
    if cluster["top_bins"]:
        print("\n── Top Liquidation Price Bins ──────────────────────────────────────────")
        mx = max(b["usd"] for b in cluster["top_bins"]) or 1.0
        for b in cluster["top_bins"]:
            bar = "█" * int(round(24 * b["usd"] / mx))
            print(f"  ${b['bin_low']:>8,.0f}~${b['bin_high']:<8,.0f} {bar:<24} {fmt_usd(b['usd']):>9} ({b['count']})")

    print("\n── Timeline ────────────────────────────────────────────────────────────")
    cum = 0.0
    shown = 0
    for r in tl:
        cum += r["notional_usd"]
        if max_rows and shown >= max_rows:
            continue
        icon = "🔴" if r["side"] == "LONG" else "🟢"
        print(
            f"  T+{r['ts'] - t0:6.2f}s {_ts_ms(r['ts'], tz_h)} {icon} {r['symbol']:<12} "
            f"{fmt_usd(r['notional_usd']):>9} @ ${r['price']:<9,.1f}  Σ {fmt_usd(cum):>9}"
        )
        shown += 1
    if shown < len(tl):
        print(f"  ... {len(tl) - shown} more rows hidden (use --rows 0 to show all)")

    tl_sum = sum(r["notional_usd"] for r in tl)
    cnt, raw_sum = db.conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(notional_usd), 0) FROM liquidations WHERE ts BETWEEN ? AND ?",
        (t0, t1),
    ).fetchone()
    print("\n── Cross-check vs raw liquidations table ───────────────────────────────")
    if cnt == 0:
        print("  raw table has no rows in this range (store_all_liquidations off, or purged)")
    else:
        print(f"  timeline: {len(tl)} rows / {fmt_usd(tl_sum)}   raw: {cnt} rows / {fmt_usd(raw_sum)}")
    _print_trade_flow(db, ev["id"], tz_h)
    print("═" * W)


def _print_trade_flow(db: Database, event_id: str, tz_h: float) -> None:
    rows = db.trade_flows(event_id)
    if not rows:
        return
    print("\n── Binance BTCUSDT · 秒级成交流 ─────────────────────────────────────")
    phases = {"trigger": "触发前", "close": "收口前", "after": "收口后"}
    for row in rows:
        label = phases[row["phase"]]
        print(f" {label} {_ts_ms(row['anchor_ts'], tz_h)}"
              + (" · 等待样本" if row["summary_json"] is None else ""))
        if row["summary_json"] is None:
            continue
        summary = json.loads(row["summary_json"])
        for key, market in (("SPOT", "现货"), ("USDT", "永续")):
            compact = []
            for seconds, win in summary[key].items():
                if not win["complete"]:
                    compact.append(f"{seconds}s 缺样")
                    continue
                move = win["move_bps"]
                move_label = f"{move:+.1f}bp" if move is not None else "无成交"
                amount = f"{win['net_usdt']:+,.0f} USDT"
                net_share = f" ({win['imbalance']:+.0%})" if win["imbalance"] is not None else ""
                compact.append(f"{seconds}s {amount}{net_share} / {move_label}")
            print(f"   {market} {' · '.join(compact)}")


def _print_post_close_outcomes(db: Database, retest: dict) -> None:
    """Report price outcomes over fully observed post-close windows."""
    start = retest["start_ts"]
    rows = db.get_metrics_range(start, start + 29 * 60)
    short = retest["side"] == "SHORT"
    field = "usdt_high" if short else "usdt_low"
    ref = retest.get("reference_close")
    print(" Post-close   : Binance BTCUSDT · 完整分钟")
    for minutes in (5, 15, 30):
        end = start + minutes * 60
        prices = [row[field] for row in rows if row["minute_ts"] < end and row[field] is not None]
        if len(prices) != minutes:
            print(f"   {minutes:2}m  样本 {len(prices)}/{minutes}")
            continue
        worst = max(prices) if short else min(prices)
        broke = worst > retest["extreme"] if short else worst < retest["extreme"]
        if ref and ref > 0:
            adverse = max(0.0, (worst - ref if short else ref - worst) / ref) * 100
            adverse_label = f"{adverse:.2f}%"
        else:
            adverse_label = "缺收口参考价"
        print(f"   {minutes:2}m  {'越过密集带远边' if broke else '守住密集带远边'} · 最大逆向波动 {adverse_label}")


def cmd_test_telegram(cfg: dict) -> int:
    n = make_notifier(cfg, force=True)
    if n is None:
        print("Telegram not configured. Set [telegram] bot_token/chat_id or BTCTRACE_TG_TOKEN / BTCTRACE_TG_CHAT_ID.")
        return 1
    ok = n.deliver(
        "\n".join([
            "🧪 *BTCTrace 测试讯息*",
            "BTCTrace 的 Telegram 测试通知已送达。✅",
        ])
    )
    n.close(1)
    print("✅ test message sent" if ok else "❌ failed to send")
    return 0 if ok else 1


def main() -> None:
    ap = argparse.ArgumentParser(description="BTCTrace - Dedicated BTC liquidation & overnight risk monitor")
    ap.add_argument("-c", "--config", default="config.yaml")
    ap.add_argument("--db", help="override storage.path")
    ap.add_argument("--probe", action="store_true", help="smoke-test Binance BTC WS & REST endpoints")
    ap.add_argument("--check", action="store_true", help="run bedtime tree-hanging risk checkup once and exit")
    ap.add_argument("--night", nargs="?", type=float, const=0.0, help="run overnight report for N hours (default from config)")
    ap.add_argument("--simulate", action="store_true", help="run offline synthetic cascade simulation")
    ap.add_argument("--list-events", action="store_true", help="print recorded events and exit")
    ap.add_argument("--replay", metavar="EVENT_ID", help="replay stored event ('latest' or id prefix)")
    ap.add_argument("--rows", type=int, default=60, help="max timeline rows in replay (0 = all)")
    ap.add_argument("--test-telegram", action="store_true", help="send test Telegram message and exit")
    args = ap.parse_args()

    cfg = load_config(args.config)
    logging.basicConfig(
        level=getattr(logging, str(cfg["logging"]["level"]).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )
    if args.db:
        cfg["storage"]["path"] = args.db

    if args.probe:
        sys.exit(cmd_probe(cfg))
    if args.check:
        sys.exit(cmd_check(cfg))
    if args.night is not None:
        sys.exit(cmd_night(cfg, args.night if args.night > 0 else None))
    if args.test_telegram:
        sys.exit(cmd_test_telegram(cfg))
    if args.list_events:
        cmd_list_events(cfg)
        return
    if args.replay:
        sys.exit(cmd_replay(cfg, args.replay, args.rows))

    if args.simulate:
        if not args.db:
            cfg["storage"]["path"] = "btctrace_sim.db"
        cfg["detection"].update(
            window_seconds=12,
            min_total_usd=400_000,
            min_active_seconds=6,
            quiet_seconds=4,
            baseline_multiplier=0.0,
        )
        asyncio.run(run(cfg, simulate=True))
        return

    lock_handle = None
    if cfg.get("safety", {}).get("enable_singleton_lock", True):
        lock_path = Path(cfg["storage"]["path"]).with_suffix(".lock")
        try:
            lock_handle = _acquire_singleton_lock(lock_path)
        except RuntimeError as exc:
            log.error("%s", exc)
            sys.exit(1)
    try:
        asyncio.run(run(cfg, simulate=False))
    finally:
        _release_singleton_lock(lock_handle)


if __name__ == "__main__":
    main()
