"""btctrace - SQLite 存储层（纯标准库 sqlite3，WAL 模式 + 线程锁）。

Tables
------
liquidations   : BTC 原始爆倉记录（U本位 USDT/USDC + 币本位 COINM）
btc_metrics_1m : BTC 分钟级微观结构状态（Spot/Perp 价格与主动买卖差、双市场 OI、基差、费率、多空比）
events         : BTC 爆仓脉冲事件摘要与衰竭评分快照
event_timeline : 事件时间轴（每笔强平一列）
settings       : 动态参数与每日定时任务已发日期记录（不受 retention 清理）
"""
from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Iterable, Sequence

SCHEMA = """
CREATE TABLE IF NOT EXISTS liquidations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           REAL    NOT NULL,
    symbol       TEXT    NOT NULL,
    market       TEXT    NOT NULL,          -- USDT | USDC | COINM
    side         TEXT    NOT NULL,          -- LONG = 多单被爆, SHORT = 空单被爆
    price        REAL    NOT NULL,
    qty_btc      REAL    NOT NULL,
    notional_usd REAL    NOT NULL,
    exchange     TEXT    NOT NULL DEFAULT 'binance'
);
CREATE INDEX IF NOT EXISTS idx_liq_ts ON liquidations(ts);

CREATE TABLE IF NOT EXISTS btc_metrics_1m (
    minute_ts            INTEGER PRIMARY KEY,   -- Unix 秒（对齐 60s 整分）
    spot_close           REAL,
    usdt_mark            REAL,
    usdt_close           REAL,
    usdt_high            REAL,
    usdt_low             REAL,
    usdt_index           REAL,
    coinm_mark           REAL,
    usdt_basis_pct       REAL,
    coinm_basis_pct      REAL,
    usdt_funding_pct     REAL,
    coinm_funding_pct    REAL,
    oi_usdt_btc          REAL,
    oi_usdc_btc          REAL,
    oi_coinm_btc         REAL,
    oi_total_btc         REAL,
    spot_vol_usd         REAL,
    spot_delta_usd       REAL,
    perp_vol_usd         REAL,
    perp_delta_usd       REAL,
    top_ls_usdt          REAL,
    global_ls_usdt       REAL,
    top_ls_coinm         REAL,
    global_ls_coinm      REAL,
    oi_bybit_btc         REAL,
    oi_okx_btc           REAL,
    oi_global_btc        REAL,
    bybit_funding_pct    REAL,
    okx_funding_pct      REAL,
    coinbase_price       REAL,
    coinbase_premium_pct REAL
);

CREATE TABLE IF NOT EXISTS events (
    id                TEXT PRIMARY KEY,
    started_at        REAL NOT NULL,
    ended_at          REAL,
    status            TEXT NOT NULL,        -- open | closed | interrupted
    trigger_reason    TEXT,                 -- notional | density
    is_night_mode     INTEGER NOT NULL DEFAULT 0,
    trigger_total_usd REAL,
    peak_window_usd   REAL,
    total_usd         REAL,
    long_usd          REAL,
    short_usd         REAL,
    usdt_usd          REAL,
    usdc_usd          REAL,
    coinm_usd         REAL,
    binance_usd       REAL DEFAULT 0,
    bybit_usd         REAL DEFAULT 0,
    okx_usd           REAL DEFAULT 0,
    n_exchanges       INTEGER DEFAULT 1,
    n_liquidations    INTEGER,
    active_seconds    INTEGER,
    price_low         REAL,
    price_high        REAL,
    vwap_price        REAL,
    cluster_low       REAL,
    cluster_high      REAL,
    cluster_usd       REAL,
    cluster_share_pct REAL,
    exhaustion_score  REAL,
    verdict           TEXT,                 -- reversal_watch | neutral | trend_danger
    dominant_side     TEXT,                 -- LONG | SHORT
    analysis_json     TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_started ON events(started_at);

CREATE TABLE IF NOT EXISTS event_timeline (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id     TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    ts           REAL NOT NULL,
    symbol       TEXT NOT NULL,
    market       TEXT NOT NULL,
    side         TEXT NOT NULL,
    price        REAL NOT NULL,
    qty_btc      REAL NOT NULL,
    notional_usd REAL NOT NULL,
    exchange     TEXT NOT NULL DEFAULT 'binance',
    arrival      REAL
);
CREATE INDEX IF NOT EXISTS idx_tl_event ON event_timeline(event_id, ts);

CREATE TABLE IF NOT EXISTS settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS feed_intervals (
    source TEXT NOT NULL,
    start_ts REAL NOT NULL,
    end_ts REAL NOT NULL,
    PRIMARY KEY (source, start_ts)
);
CREATE INDEX IF NOT EXISTS idx_feed_intervals_end ON feed_intervals(end_ts);

CREATE TABLE IF NOT EXISTS event_trade_flow (
    event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    phase TEXT NOT NULL,
    anchor_ts INTEGER NOT NULL,
    summary_json TEXT,
    PRIMARY KEY (event_id, phase)
);
"""

_MIGRATIONS: dict[str, list[tuple[str, str]]] = {
    "liquidations": [
        ("exchange", "TEXT NOT NULL DEFAULT 'binance'"),
        ("arrival", "REAL"),
    ],
    "event_timeline": [
        ("exchange", "TEXT NOT NULL DEFAULT 'binance'"),
        ("arrival", "REAL"),
    ],
    "events": [
        ("binance_usd", "REAL DEFAULT 0"),
        ("bybit_usd", "REAL DEFAULT 0"),
        ("okx_usd", "REAL DEFAULT 0"),
        ("n_exchanges", "INTEGER DEFAULT 1"),
    ],
    "btc_metrics_1m": [
        ("coinbase_premium_cg_pct", "REAL"),
        ("coinbase_premium_usd_pct", "REAL"),
        ("usdt_close", "REAL"),
        ("usdt_high", "REAL"),
        ("usdt_low", "REAL"),
        ("oi_bybit_btc", "REAL"),
        ("oi_okx_btc", "REAL"),
        ("oi_global_btc", "REAL"),
        ("bybit_funding_pct", "REAL"),
        ("okx_funding_pct", "REAL"),
        ("coinbase_price", "REAL"),
        ("coinbase_premium_pct", "REAL"),
    ],
}

METRIC_COLS = (
    "minute_ts",
    "spot_close", "usdt_mark", "usdt_index", "coinm_mark",
    "usdt_close", "usdt_high", "usdt_low",
    "usdt_basis_pct", "coinm_basis_pct", "usdt_funding_pct", "coinm_funding_pct",
    "oi_usdt_btc", "oi_usdc_btc", "oi_coinm_btc", "oi_total_btc",
    "spot_vol_usd", "spot_delta_usd", "perp_vol_usd", "perp_delta_usd",
    "top_ls_usdt", "global_ls_usdt", "top_ls_coinm", "global_ls_coinm",
    "oi_bybit_btc", "oi_okx_btc", "oi_global_btc",
    "bybit_funding_pct", "okx_funding_pct", "coinbase_price", "coinbase_premium_pct", "coinbase_premium_usd_pct",
    "coinbase_premium_cg_pct",
)

_METRIC_UPSERT_SQL = (
    f"INSERT INTO btc_metrics_1m({','.join(METRIC_COLS)}) "
    f"VALUES({','.join(':' + c for c in METRIC_COLS)}) "
    "ON CONFLICT(minute_ts) DO UPDATE SET "
    + ",".join(
        f"{c}=COALESCE(excluded.{c}, btc_metrics_1m.{c})"
        for c in METRIC_COLS if c != "minute_ts"
    )
)


def _normalize_metric_row(row: dict) -> dict:
    return {c: row.get(c) for c in METRIC_COLS}


class Database:
    def __init__(self, path: str = "btctrace.db", *, readonly: bool = False) -> None:
        self.readonly = readonly
        p = Path(path)
        self._lock = threading.RLock()
        if readonly:
            if path == ":memory:" or not p.exists():
                raise FileNotFoundError(path)
            uri = p.resolve().as_uri() + "?mode=ro"
            self.path = str(p)
            self.conn = sqlite3.connect(uri, uri=True, timeout=10, check_same_thread=False)
            self.conn.row_factory = sqlite3.Row
            self.conn.execute("PRAGMA query_only=ON")
            self.conn.execute("PRAGMA foreign_keys=ON")
            self.conn.execute("PRAGMA busy_timeout=5000")
            return
        if p.parent != Path("."):
            p.parent.mkdir(parents=True, exist_ok=True)
        self.path = str(p)
        self.conn = sqlite3.connect(self.path, timeout=10, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.executescript(SCHEMA)
        self._migrate_schema()
        self.conn.commit()

    def _migrate_schema(self) -> None:
        """为已有旧版数据库平滑补齐新字段，绝不丢弃历史数据。"""
        with self._lock, self.conn:
            for table, cols in _MIGRATIONS.items():
                existing = {
                    r["name"]
                    for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
                for col_name, col_def in cols:
                    if col_name not in existing:
                        self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}")

    # ---------------------------------------------------------------- writes
    def insert_liquidations(self, rows: Iterable[Sequence]) -> None:
        """rows: (ts, symbol, market, side, price, qty_btc, notional_usd[, exchange[, arrival]])"""
        norm = [
            tuple(r) if len(r) >= 9 else (*r, None) if len(r) == 8 else (*r, "binance", None)
            for r in rows
        ]
        if not norm:
            return
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT INTO liquidations(ts, symbol, market, side, price, qty_btc, notional_usd, exchange, arrival) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                norm,
            )

    def upsert_metric_1m(self, row: dict) -> None:
        with self._lock, self.conn:
            self.conn.execute(_METRIC_UPSERT_SQL, _normalize_metric_row(row))

    def upsert_metrics_bulk(self, rows: Iterable[dict]) -> None:
        norm = [_normalize_metric_row(r) for r in rows]
        if not norm:
            return
        with self._lock, self.conn:
            self.conn.executemany(_METRIC_UPSERT_SQL, norm)

    def upsert_event(self, row: dict) -> None:
        with self._lock, self.conn:
            self._write_event(row)

    def _write_event(self, row: dict) -> None:
        cols = list(row)
        sql = (
            f"INSERT INTO events({','.join(cols)}) "
            f"VALUES({','.join(':' + c for c in cols)}) "
            f"ON CONFLICT(id) DO UPDATE SET "
            f"{','.join(f'{c}=excluded.{c}' for c in cols if c != 'id')}"
        )
        self.conn.execute(sql, row)

    def add_timeline(self, rows: Iterable[Sequence]) -> None:
        with self._lock, self.conn:
            self._write_timeline(rows)

    def _write_timeline(self, rows: Iterable[Sequence]) -> None:
        norm = [
            tuple(r) if len(r) >= 10 else (*r, None) if len(r) == 9 else (*r, "binance", None)
            for r in rows
        ]
        if not norm:
            return
        self.conn.executemany(
            "INSERT INTO event_timeline(event_id, ts, symbol, market, side, price, qty_btc, notional_usd, exchange, arrival) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)", norm)

    def finalize_event(self, row: dict, timeline: list, flows: list) -> None:
        with self._lock, self.conn:
            previous = self.conn.execute("SELECT status FROM events WHERE id=?", (row["id"],)).fetchone()
            if previous and previous["status"] == row["status"]:
                return
            self._write_event(row)
            self._write_timeline(timeline)
            self.conn.executemany(
                "INSERT INTO event_trade_flow(event_id,phase,anchor_ts,summary_json) VALUES(?,?,?,?) "
                "ON CONFLICT(event_id,phase) DO UPDATE SET summary_json=excluded.summary_json", flows)

    # ----------------------------------------------------------- maintenance
    def recover_open_events(self) -> int:
        with self._lock, self.conn:
            cur = self.conn.execute(
                "UPDATE events SET status='interrupted' WHERE status='open'"
            )
            return cur.rowcount

    def purge(self, retention_days: float) -> None:
        if retention_days <= 0:
            return
        cutoff = time.time() - retention_days * 86400
        with self._lock:
            with self.conn:
                self.conn.execute("DELETE FROM liquidations WHERE ts < ?", (cutoff,))
                self.conn.execute("DELETE FROM btc_metrics_1m WHERE minute_ts < ?", (int(cutoff),))
                self.conn.execute("DELETE FROM feed_intervals WHERE end_ts < ?", (cutoff,))
                self.conn.execute(
                    "DELETE FROM events WHERE COALESCE(ended_at, started_at) < ?", (cutoff,)
                )
            self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)")

    # ----------------------------------------------------------------- reads
    def list_events(self, limit: int = 20) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT * FROM events ORDER BY started_at DESC LIMIT ?", (limit,)
            ).fetchall()

    def find_events(self, ref: str) -> list[sqlite3.Row]:
        with self._lock:
            if ref == "latest":
                return self.conn.execute(
                    "SELECT * FROM events ORDER BY started_at DESC LIMIT 1"
                ).fetchall()
            rows = self.conn.execute(
                "SELECT * FROM events WHERE id=?", (ref,)
            ).fetchall()
            if not rows:
                rows = self.conn.execute(
                    "SELECT * FROM events WHERE id LIKE ? ORDER BY started_at DESC",
                    (ref + "%",),
                ).fetchall()
            return rows

    def get_timeline(self, event_id: str) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT * FROM event_timeline WHERE event_id=? ORDER BY ts", (event_id,)
            ).fetchall()

    def pending_retests(self) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT id, is_night_mode, analysis_json FROM events "
                "WHERE status='closed' AND CASE WHEN json_valid(analysis_json) "
                "THEN json_extract(analysis_json, '$.retest.status') = 'pending' ELSE 0 END",
            ).fetchall()

    def update_event_analysis(self, event_id: str, analysis_json: str) -> None:
        with self._lock, self.conn:
            self.conn.execute("UPDATE events SET analysis_json=? WHERE id=?", (analysis_json, event_id))

    def save_feed_intervals(self, rows: Iterable[Sequence]) -> None:
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT INTO feed_intervals(source, start_ts, end_ts) VALUES(?,?,?) "
                "ON CONFLICT(source, start_ts) DO UPDATE SET end_ts=MAX(end_ts,excluded.end_ts)",
                rows,
            )

    def feed_coverage(self, start: float, end: float) -> dict[str, float]:
        if end <= start:
            return {}
        with self._lock:
            return dict(self.conn.execute(
                "SELECT source, MIN(1.0, SUM(MIN(end_ts,?)-MAX(start_ts,?))/(? - ?)) "
                "FROM feed_intervals WHERE start_ts < ? AND end_ts > ? GROUP BY source",
                (end, start, end, start, end, start),
            ).fetchall())

    def save_trade_flow(self, event_id: str, phase: str, anchor: int, summary_json: str | None) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO event_trade_flow(event_id,phase,anchor_ts,summary_json) "
                "SELECT ?,?,?,? WHERE EXISTS (SELECT 1 FROM events WHERE id=?) "
                "ON CONFLICT(event_id,phase) DO UPDATE SET summary_json=excluded.summary_json",
                (event_id, phase, anchor, summary_json, event_id),
            )

    def trade_flows(self, event_id: str | None = None) -> list[sqlite3.Row]:
        with self._lock:
            if event_id is None:
                return self.conn.execute(
                    "SELECT * FROM event_trade_flow WHERE summary_json IS NULL ORDER BY anchor_ts"
                ).fetchall()
            return self.conn.execute(
                "SELECT * FROM event_trade_flow WHERE event_id=? ORDER BY anchor_ts, phase", (event_id,)
            ).fetchall()

    def get_metrics_range(self, start_ts: float, end_ts: float) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT * FROM btc_metrics_1m WHERE minute_ts >= ? AND minute_ts <= ? ORDER BY minute_ts ASC",
                (int(start_ts), int(end_ts)),
            ).fetchall()

    def get_liquidations_range(self, start_ts: float, end_ts: float) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT * FROM liquidations WHERE ts >= ? AND ts <= ? ORDER BY ts ASC",
                (float(start_ts), float(end_ts)),
            ).fetchall()

    def get_events_range(self, start_ts: float, end_ts: float) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT * FROM events WHERE started_at >= ? AND started_at <= ? ORDER BY started_at ASC",
                (float(start_ts), float(end_ts)),
            ).fetchall()

    # --------------------------------------------------------------- settings
    def claim_report(self, slot: str, date: str) -> bool:
        key = f"scheduler.delivery.{slot}"
        with self._lock, self.conn:
            cur = self.conn.execute(
                "INSERT INTO settings(key,value,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at "
                "WHERE settings.value NOT IN (?,?,?)",
                (key, f"{date} sending", time.time(), f"{date} sending", f"{date} unknown", f"{date} sent"))
            return cur.rowcount == 1

    def reset_report_slot(self, slot: str) -> None:
        with self._lock, self.conn:
            self.conn.execute("DELETE FROM settings WHERE key=? OR (key=? AND value LIKE '% sent')",
                              (f"scheduler.last_{slot}_date", f"scheduler.delivery.{slot}"))

    def recover_report_deliveries(self) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE settings SET value=replace(value,' sending',' unknown'), updated_at=? "
                "WHERE key IN ('scheduler.delivery.bedtime','scheduler.delivery.morning') AND value LIKE '% sending'",
                (time.time(),))

    def begin_event_notice(self, event_id: str, kind: str) -> None:
        self.set_settings({"event.delivery.latest": f"{event_id} {kind} sending"})

    def finish_event_notice(self, event_id: str, kind: str, outcome: str) -> None:
        """Record the receipt only while this notice is still the in-flight one."""
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE settings SET value=?, updated_at=? WHERE key=? AND value=?",
                (f"{event_id} {kind} {outcome}", time.time(),
                 "event.delivery.latest", f"{event_id} {kind} sending"),
            )

    def record_event_notice(self, event_id: str, kind: str, outcome: str) -> None:
        self.set_settings({"event.delivery.latest": f"{event_id} {kind} {outcome}"})

    def recover_event_notices(self) -> None:
        """A crash while sending stays unknown and is not retried."""
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE settings SET value=replace(value,' sending',' unknown'), updated_at=? "
                "WHERE key='event.delivery.latest' AND value LIKE '% sending'",
                (time.time(),),
            )

    def get_settings(self, prefix: str = "") -> dict[str, str]:
        with self._lock:
            if prefix:
                rows = self.conn.execute(
                    "SELECT key, value FROM settings WHERE key LIKE ?", (prefix + "%",)
                ).fetchall()
            else:
                rows = self.conn.execute("SELECT key, value FROM settings").fetchall()
            return {r["key"]: r["value"] for r in rows}

    def set_settings(self, items: dict[str, str]) -> None:
        if not items:
            return
        now = time.time()
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT INTO settings(key, value, updated_at) VALUES (?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                [(k, str(v), now) for k, v in items.items()],
            )

    def delete_settings(self, keys: Iterable[str] | None = None, prefix: str = "") -> int:
        with self._lock, self.conn:
            if keys is not None:
                key_list = list(keys)
                if not key_list:
                    return 0
                placeholders = ",".join("?" for _ in key_list)
                cur = self.conn.execute(
                    f"DELETE FROM settings WHERE key IN ({placeholders})", key_list
                )
            elif prefix:
                cur = self.conn.execute(
                    "DELETE FROM settings WHERE key LIKE ?", (prefix + "%",)
                )
            else:
                cur = self.conn.execute("DELETE FROM settings")
            return cur.rowcount

    def close(self) -> None:
        with self._lock:
            try:
                if not self.readonly:
                    self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                self.conn.close()
