"""btctrace - Telegram 通知、指令长轮询与卡片格式化。"""
from __future__ import annotations

from concurrent.futures import Future
import hashlib
import http.client
import json
import logging
import os
import queue
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from analyzer import (
    RETEST_STATUS_LABELS,
    BtcPulseDetector,
    Event,
    build_bedtime_checkup,
    build_morning_report,
    event_retest_label,
)
from collector import MarketState
from config import (
    PARAM_SPECS,
    fmt_net_usd,
    fmt_param_value,
    fmt_usd,
    is_in_time_window,
    local_dt,
    parse_set_args,
    resolve_param_key,
)
from database import Database
from market_feeds import liquidation_feeds

log = logging.getLogger("btctrace")

_MD_SPECIAL = re.compile(r"([_*\[\]()~`>#+\-=|{}.!\\])")
_MD_UNESCAPE = re.compile(r"\\([_*\[\]()~`>#+\-=|{}.!\\])")


def md(s) -> str:
    return _MD_SPECIAL.sub(r"\\\1", str(s))


def _md_code(s) -> str:
    return str(s).replace("\\", "\\\\").replace("`", "\\`")


def _plain(text: str) -> str:
    cleaned = _MD_UNESCAPE.sub(r"\1", text).replace("*", "").replace("`", "")
    lines = []
    for line in cleaned.splitlines():
        if line.startswith("_") and line.endswith("_") and len(line) >= 2:
            line = line[1:-1]
        lines.append(line)
    return "\n".join(lines)


def _fmt_price(p: float | None) -> str:
    if p is None:
        return "—"
    return f"${p:,.0f}" if p >= 1000 else f"${p:,.2f}"


def _fmt_duration(seconds: float) -> str:
    s = max(0, int(seconds))
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    if d:
        return f"{d}d {h}h"
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


def _fmt_local_ts(ts: float | None = None, tz_offset_hours: float = 8.0) -> str:
    dt = local_dt(time.time() if ts is None else ts, tz_offset_hours)
    return f"{dt.strftime('%Y-%m-%d %H:%M:%S')} (UTC{tz_offset_hours:+g})"


def _fmt_local_hm(ts: float, tz_offset_hours: float = 8.0) -> str:
    return local_dt(ts, tz_offset_hours).strftime("%H:%M")


def _fmt_cluster(cluster: dict | None) -> str:
    if not cluster or cluster.get("cluster_low") is None:
        return "—"
    lo = cluster["cluster_low"]
    hi = cluster["cluster_high"]
    usd = cluster.get("cluster_usd") or 0.0
    sh = cluster.get("cluster_share_pct") or 0.0
    if abs(hi - lo) < 1.0:
        return f"{_fmt_price(lo)} ({fmt_usd(usd)}, 占 {sh:.0f}%)"
    return f"{_fmt_price(lo)} ~ {_fmt_price(hi)} ({fmt_usd(usd)}, 占 {sh:.0f}%)"


# --------------------------------------------------------------------------
# 进程资源监控（纯标准库，无外部依赖）
# --------------------------------------------------------------------------
class _ProcStatsSampler:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._prev_wall = time.monotonic()
        self._prev_cpu = time.process_time()
        self._last_pct = 0.0

    def sample_cpu_pct(self) -> float:
        with self._lock:
            now_wall = time.monotonic()
            now_cpu = time.process_time()
            dt = now_wall - self._prev_wall
            if dt >= 2.0:
                self._last_pct = max(0.0, (now_cpu - self._prev_cpu) / dt * 100.0)
                self._prev_wall = now_wall
                self._prev_cpu = now_cpu
                return self._last_pct
            if self._last_pct == 0.0 and dt > 0.05:
                return max(0.0, (now_cpu - self._prev_cpu) / dt * 100.0)
            return self._last_pct


_PROC_SAMPLER = _ProcStatsSampler()


def _read_process_memory() -> tuple[float | None, float | None]:
    """返回 (rss_mb, mem_pct)，读取失败时安全降级为 None。"""
    try:
        proc_status = Path("/proc/self/status")
        if proc_status.exists():
            rss_kb = None
            for line in proc_status.read_text(encoding="utf-8", errors="ignore").splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        rss_kb = float(parts[1])
                    break
            total_kb = None
            meminfo = Path("/proc/meminfo")
            if meminfo.exists():
                for line in meminfo.read_text(encoding="utf-8", errors="ignore").splitlines():
                    if line.startswith("MemTotal:"):
                        parts = line.split()
                        if len(parts) >= 2:
                            total_kb = float(parts[1])
                        break
            if rss_kb is not None:
                rss_mb = rss_kb / 1024.0
                mem_pct = (100.0 * rss_kb / total_kb) if (total_kb and total_kb > 0) else None
                return rss_mb, mem_pct

        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            class _MemCounters(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            class _MemStatusEx(ctypes.Structure):
                _fields_ = [
                    ("dwLength", wintypes.DWORD),
                    ("dwMemoryLoad", wintypes.DWORD),
                    ("ullTotalPhys", ctypes.c_uint64),
                    ("ullAvailPhys", ctypes.c_uint64),
                    ("ullTotalPageFile", ctypes.c_uint64),
                    ("ullAvailPageFile", ctypes.c_uint64),
                    ("ullTotalVirtual", ctypes.c_uint64),
                    ("ullAvailVirtual", ctypes.c_uint64),
                    ("ullAvailExtendedVirtual", ctypes.c_uint64),
                ]

            cnt = _MemCounters()
            cnt.cb = ctypes.sizeof(_MemCounters)
            k32 = ctypes.windll.kernel32
            k32.GetCurrentProcess.restype = wintypes.HANDLE
            h_proc = k32.GetCurrentProcess()
            get_mem = getattr(k32, "K32GetProcessMemoryInfo", None) or ctypes.windll.psapi.GetProcessMemoryInfo
            get_mem.argtypes = [wintypes.HANDLE, ctypes.POINTER(_MemCounters), wintypes.DWORD]
            get_mem.restype = wintypes.BOOL
            rss_mb = None
            if get_mem(h_proc, ctypes.byref(cnt), cnt.cb):
                rss_mb = cnt.WorkingSetSize / (1024.0 * 1024.0)
            ms = _MemStatusEx()
            ms.dwLength = ctypes.sizeof(_MemStatusEx)
            k32.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(_MemStatusEx)]
            k32.GlobalMemoryStatusEx.restype = wintypes.BOOL
            mem_pct = None
            if rss_mb is not None and k32.GlobalMemoryStatusEx(ctypes.byref(ms)) and ms.ullTotalPhys > 0:
                mem_pct = 100.0 * cnt.WorkingSetSize / ms.ullTotalPhys
            return rss_mb, mem_pct

        import resource  # type: ignore

        rss = float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        rss_mb = rss / (1024.0 * 1024.0) if sys.platform == "darwin" else rss / 1024.0
        return rss_mb, None
    except Exception:
        return None, None


def get_process_stats() -> dict[str, float | None]:
    cpu_pct = _PROC_SAMPLER.sample_cpu_pct()
    rss_mb, mem_pct = _read_process_memory()
    return {"cpu_pct": cpu_pct, "rss_mb": rss_mb, "mem_pct": mem_pct}


def format_process_stats(stats: dict[str, float | None] | None = None) -> str:
    st = stats if stats is not None else get_process_stats()
    cpu = st.get("cpu_pct")
    rss_mb = st.get("rss_mb")
    mem_pct = st.get("mem_pct")
    cpu_str = f"CPU {cpu:.1f}%" if cpu is not None else "CPU —"
    if rss_mb is None:
        mem_str = "内存 —"
    elif mem_pct is not None:
        mem_str = f"内存 {rss_mb:.1f} MB ({mem_pct:.1f}%)"
    else:
        mem_str = f"内存 {rss_mb:.1f} MB"
    return f"{cpu_str} · {mem_str}"


# --------------------------------------------------------------------------
# Telegram Bot 推送线程与长轮询指令线程
# --------------------------------------------------------------------------
class TelegramNotifier:
    API = "https://api.telegram.org"

    def __init__(self, token: str, chat_id: str, timeout: float = 20.0) -> None:
        self.token = token
        self.chat_id = chat_id
        self.timeout = timeout
        self.q: queue.Queue = queue.Queue(maxsize=100)
        self.thread = threading.Thread(target=self._worker, name="tg-notifier", daemon=True)
        self.thread.start()

    def send(self, text: str) -> Future:
        receipt = Future()
        try:
            self.q.put_nowait((text, receipt))
        except queue.Full:
            log.warning("telegram queue full, message dropped")
            receipt.set_result("failed")
        return receipt

    def close(self, timeout: float = 8.0) -> None:
        try:
            self.q.put(None, timeout=1)
        except queue.Full:
            return
        self.thread.join(timeout)

    def _worker(self) -> None:
        while True:
            item = self.q.get()
            if item is None:
                return
            text, receipt = item
            if not receipt.set_running_or_notify_cancel():
                continue
            try:
                outcome = self.delivery_result(text)
            except Exception:
                log.exception("telegram worker error")
                outcome = "unknown"
            receipt.set_result(outcome)

    def _post(self, text: str, parse_mode: str | None) -> bool:
        payload = {"chat_id": self.chat_id, "text": text, "disable_web_page_preview": True}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        req = urllib.request.Request(
            f"{self.API}/bot{self.token}/sendMessage",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            reply = json.loads(resp.read())
            return isinstance(reply, dict) and reply.get("ok") is True and isinstance(
                (reply.get("result") or {}).get("message_id"), int)

    def deliver(self, text: str) -> bool:
        return self.delivery_result(text) == "sent"

    def delivery_result(self, text: str) -> str:
        parse_mode: str | None = "MarkdownV2"
        rl_attempts = 0
        retried = False

        while True:
            try:
                if not self._post(text, parse_mode):
                    log.warning("telegram returned no confirmation; delivery unknown")
                    return "unknown"
                if retried:
                    log.info("telegram message delivered after retry")
                return "sent"
            except urllib.error.HTTPError as e:
                try:
                    body = json.loads(e.read().decode("utf-8", "replace"))
                except Exception:
                    body = {}
                finally:
                    e.close()
                desc = body.get("description", "") if isinstance(body, dict) else ""
                if e.code == 429:
                    rl_attempts += 1
                    if rl_attempts > 3:
                        log.warning("telegram rate limited (429), giving up after %d retries", rl_attempts - 1)
                        return "failed"
                    try:
                        wait = float((body.get("parameters") or {}).get("retry_after", 3))
                    except (TypeError, ValueError):
                        wait = 3.0
                    sleep_s = min(max(wait, 1.0) + 1.0, 65.0)
                    log.warning("telegram rate limited (429), retry in %.0fs", sleep_s)
                    time.sleep(sleep_s)
                    retried = True
                    continue
                if e.code == 400 and "parse" in desc.lower() and parse_mode:
                    log.warning("telegram rejected MarkdownV2 (%s); resending as plain text", desc)
                    text, parse_mode = _plain(text), None
                    retried = True
                    continue
                log.warning("telegram HTTP %s: %s", e.code, desc or e.reason)
                return "unknown" if e.code >= 500 else "failed"
            except (OSError, http.client.HTTPException, ValueError, AttributeError, TypeError) as exc:
                # The remote service may have accepted the POST before the response was lost.
                log.warning("telegram delivery unknown (%s)", type(exc).__name__)
                return "unknown"


def make_notifier(cfg: dict, force: bool = False) -> TelegramNotifier | None:
    t = cfg.get("telegram", {})
    if not (t.get("enabled") or force):
        return None
    token = os.environ.get("BTCTRACE_TG_TOKEN") or str(t.get("bot_token") or "")
    chat = os.environ.get("BTCTRACE_TG_CHAT_ID") or str(t.get("chat_id") or "")
    if ":" not in token or not chat or chat.startswith("YOUR_"):
        log.warning("telegram enabled but bot_token / chat_id not configured -> notifications off")
        return None
    return TelegramNotifier(token, chat, float(t.get("timeout_seconds", 20)))


def _parse_allowed_users(raw) -> set[str]:
    if raw is None or raw == "":
        return set()
    if isinstance(raw, int) and not isinstance(raw, bool):
        return {str(raw)}
    if isinstance(raw, (list, tuple, set)):
        return {str(x).strip() for x in raw if str(x).strip()}
    return {part.strip() for part in str(raw).replace(";", ",").split(",") if part.strip()}


BOT_COMMANDS = [
    {"command": "check", "description": "睡前/即时 BTC 挂树风险体检"},
    {"command": "night", "description": "夜间复盘与拆对冲指南 (例: /night 8)"},
    {"command": "status", "description": "查看 BTC 实时指标与当前检测阈值"},
    {"command": "events", "description": "查看最近 5 次 BTC 强平事件"},
    {"command": "set", "description": "修改阈值，例: /set usd 400k bedtime 01:00"},
    {"command": "reset", "description": "恢复 config.yaml 默认阈值"},
    {"command": "readme", "description": "介绍 BTCTrace 核心功能、评分与作息机制"},
    {"command": "help", "description": "查看指令说明与参数列表"},
]


class TelegramCommandPoller:
    API = "https://api.telegram.org"

    def __init__(
        self,
        token: str,
        chat_id: str,
        on_command,
        poll_timeout: int = 25,
        allowed_users: set[str] | None = None,
        commands_menu: list[dict] | None = None,
    ) -> None:
        self.token = token
        self.chat_id = str(chat_id)
        self.on_command = on_command
        self.poll_timeout = max(1, min(int(poll_timeout), 50))
        self.allowed_users = set(allowed_users or ())
        self.commands_menu = commands_menu if commands_menu is not None else BOT_COMMANDS
        self.bot_username: str | None = None
        self._stop = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self) -> None:
        if self.thread is not None and self.thread.is_alive():
            return
        self._stop.clear()
        self.thread = threading.Thread(target=self._loop, name="tg-poller", daemon=True)
        self.thread.start()

    def close(self, timeout: float = 0.5) -> None:
        self._stop.set()
        if self.thread is not None and self.thread.is_alive():
            self.thread.join(timeout)

    def _api(self, method: str, payload: dict | None = None, http_timeout: float = 10.0):
        req = urllib.request.Request(
            f"{self.API}/bot{self.token}/{method}",
            data=json.dumps(payload or {}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=http_timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if not isinstance(body, dict) or not body.get("ok"):
            desc = body.get("description", "telegram api error") if isinstance(body, dict) else "invalid response"
            raise RuntimeError(desc)
        return body.get("result")

    def _init_bot(self) -> None:
        me = self._api("getMe", http_timeout=20.0)
        if isinstance(me, dict) and me.get("username"):
            self.bot_username = str(me["username"]).lower()
        if self.commands_menu:
            self._api("setMyCommands", {"commands": self.commands_menu}, http_timeout=20.0)

    def _process_update(self, u: dict) -> None:
        msg = u.get("message")
        if not isinstance(msg, dict):
            return
        text = msg.get("text")
        if not isinstance(text, str):
            return
        text = text.strip()
        if not text.startswith("/"):
            return
        cid = str((msg.get("chat") or {}).get("id", ""))
        if cid != self.chat_id:
            log.debug("ignored telegram command from unauthorized chat_id=%s", cid)
            return
        uid = str((msg.get("from") or {}).get("id", ""))
        if self.allowed_users and uid not in self.allowed_users:
            log.warning("ignored telegram command from unauthorized user_id=%s", uid)
            return
        head = text.split(None, 1)[0]
        if "@" in head:
            _, _, target = head.partition("@")
            if target and self.bot_username and target.lower() != self.bot_username:
                return
        self.on_command(text, cid, uid)

    def _loop(self) -> None:
        # 错开启动推送与长轮询初始化，避免代理同一出口瞬间并发触发 429
        if self._stop.wait(3.0):
            return
        try:
            self._init_bot()
        except Exception as e:
            log.warning("telegram bot command setup failed (%s: %s)", type(e).__name__, e)

        offset: int | None = None
        primed = False
        backoff = 2.0

        while not self._stop.is_set():
            try:
                if not primed:
                    updates = self._api(
                        "getUpdates",
                        {"offset": -1, "timeout": 0, "allowed_updates": ["message"]},
                        http_timeout=20.0,
                    )
                    if updates:
                        offset = max(int(u["update_id"]) for u in updates) + 1
                    primed = True
                    backoff = 2.0
                    continue

                params: dict = {"timeout": self.poll_timeout, "allowed_updates": ["message"]}
                if offset is not None:
                    params["offset"] = offset
                updates = self._api("getUpdates", params, http_timeout=self.poll_timeout + 10.0)
                backoff = 2.0
                for u in updates or []:
                    uid_int = int(u["update_id"])
                    offset = uid_int + 1 if offset is None else max(offset, uid_int + 1)
                    if self._stop.is_set():
                        return
                    try:
                        self._process_update(u)
                    except Exception:
                        log.exception("failed to process telegram update")
            except urllib.error.HTTPError as e:
                try:
                    body = json.loads(e.read().decode("utf-8", "replace"))
                except Exception:
                    body = {}
                finally:
                    e.close()
                desc = body.get("description", "") if isinstance(body, dict) else ""
                if e.code == 409:
                    log.warning("telegram getUpdates conflict (409: %s)", desc or e.reason)
                    wait = min(max(backoff, 10.0), 60.0)
                    backoff = min(backoff * 2, 60.0)
                    self._stop.wait(wait)
                elif e.code == 429:
                    try:
                        wait = float((body.get("parameters") or {}).get("retry_after", 5))
                    except (TypeError, ValueError):
                        wait = 5.0
                    sleep_s = min(max(wait, 1.0) + 1.0, 65.0)
                    log.warning("telegram getUpdates rate limited (429), retry in %.0fs", sleep_s)
                    self._stop.wait(sleep_s)
                elif e.code in (401, 404):
                    log.error("telegram getUpdates HTTP %s (%s); pausing 60s", e.code, desc or e.reason)
                    self._stop.wait(60.0)
                else:
                    log.warning("telegram getUpdates HTTP %s: %s", e.code, desc or e.reason)
                    self._stop.wait(backoff)
                    backoff = min(backoff * 2, 30.0)
            except (urllib.error.URLError, TimeoutError, OSError, ValueError, RuntimeError) as e:
                if self._stop.is_set():
                    return
                reason = getattr(e, "reason", e)
                log.warning("telegram poller error (%s: %s), retry in %.0fs", type(e).__name__, reason, backoff)
                self._stop.wait(backoff)
                backoff = min(backoff * 2, 30.0)


def make_command_poller(
    cfg: dict, notifier: TelegramNotifier | None, on_command
) -> TelegramCommandPoller | None:
    if notifier is None:
        return None
    t = cfg.get("telegram", {})
    if not t.get("commands_enabled", True):
        return None
    try:
        poll_timeout = int(t.get("poll_timeout_seconds", 25))
    except (TypeError, ValueError):
        poll_timeout = 25
    allowed = _parse_allowed_users(t.get("allowed_user_ids"))
    return TelegramCommandPoller(
        notifier.token,
        notifier.chat_id,
        on_command,
        poll_timeout=poll_timeout,
        allowed_users=allowed,
    )


def allow_start_notify(db_path: str, cooldown_s: float, max_burst: int = 2) -> bool:
    if cooldown_s <= 0:
        return True
    try:
        key = hashlib.sha1(str(Path(db_path).resolve()).encode("utf-8")).hexdigest()[:10]
        state_file = Path(tempfile.gettempdir()) / f"btctrace_start_{key}.json"
        now = time.time()
        history: list[float] = []
        if state_file.exists():
            raw = json.loads(state_file.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                history = [float(t) for t in raw if now - float(t) < cooldown_s]
        if len(history) >= max_burst:
            return False
        history.append(now)
        state_file.write_text(json.dumps(history), encoding="utf-8")
        return True
    except Exception:
        return True


# --------------------------------------------------------------------------
# 消息卡片构建
# --------------------------------------------------------------------------
def msg_rule_summary(d: dict, sch: dict) -> str:
    win = float(d["window_seconds"])
    win_s = f"{int(win)}s" if win.is_integer() else f"{win:g}s"
    quiet = float(d["quiet_seconds"])
    quiet_s = f"{int(quiet)}s" if quiet.is_integer() else f"{quiet:g}s"
    mult = float(d["baseline_multiplier"])
    base_part = "基线关闭" if mult <= 0 else f"基线 x{mult:g}"
    dens = int(d["min_active_seconds"])
    dens_part = f" · 脉冲≥{dens}s" if dens > 0 else ""
    return (
        f"日间 {win_s} ≥ {fmt_usd(float(d['min_total_usd']))} · "
        f"夜间({sch.get('sleep_window', 'off')}) x{float(d['night_multiplier']):g}"
        f"{dens_part} · {base_part} · 平息 {quiet_s}"
    )


def msg_start(
    cfg: dict,
    stale: int = 0,
    overridden: set[str] | None = None,
    commands_enabled: bool = False,
    warmup: dict | None = None,
) -> str:
    d = cfg["detection"]
    sch = cfg["schedule"]
    tz_h = float(sch.get("tz_offset_hours", 8.0))
    bed_t = sch.get("bedtime_report_time")
    morn_t = sch.get("morning_report_time")
    w_line = ""
    if warmup:
        w_kl = warmup.get("klines", 0)
        w_oi = warmup.get("oi_hours", 0)
        w_cb = warmup.get("cb_points", 0)
        cb_part = f" · {w_cb}m CB溢价" if w_cb else ""
        w_line = f"{w_kl} 条1m K线 · {w_oi}h 三所OI{cb_part}"
    lines = [
        f"🚀 *{md('BTCTrace v2 已启动上线')}*",
        f"⏱ {md('时间')}: {md(_fmt_local_ts(tz_offset_hours=tz_h))}",
        f"📡 {md('数据源')}: {md('Binance + Bybit + OKX + Coinbase (BTC 现货/全网合约/CB溢价)')}",
        f"🛡 {md('安全网')}: {md('单实例锁 · 域名限速 · 权重预警 · 429/50011 自动退避熔断')}",
        f"⚙️ {md('规则')}: {md(msg_rule_summary(d, sch))}",
        f"🌙 {md('定时')}: {md(f'睡前体检 {bed_t} · 晨间复盘 {morn_t} (UTC+8)')}",
    ]
    if w_line:
        lines.append(f"🔥 {md('暖机')}: {md(w_line)}")
    if overridden:
        lines.append(md(f"✏️ 已加载 {len(overridden)} 项 Telegram 自定义阈值 (/status 查看 · /reset 恢复)"))
    if commands_enabled:
        lines.append(md("💬 /check 挂树体检 · /night 拆对冲复盘 · /status 实时面板 · /readme 简介"))
    if stale > 0:
        lines.append(f"⚠️ {md(f'已将上次残留的 {stale} 个未完成事件标记为 interrupted')}")
    return "\n".join(lines)


def msg_safety_alert(exchange_name: str, pause_s: float, reason: str) -> str:
    mins = max(1, int(round(pause_s / 60.0)))
    lines = [
        f"🛡️ *{md('BTCTrace API 安全护盾触发熔断')}*",
        f"• {md('受限通道')}: `{_md_code(exchange_name)}`",
        f"• {md('触发原因')}: {md(reason)}",
        f"• {md('保护动作')}: {md(f'该交易所 REST 轮询已自动退避暂停 {mins} 分钟（WebSocket 与其余交易所继续运行，保护主机 IP 不被封禁）')}",
        f"• {md('排查建议')}: {md('发送 /status 查看各通道护盾状态，确认未同时运行其他高频脚本')}",
    ]
    return "\n".join(lines)


def _format_analysis_lines(ev: Event, tz_offset_hours: float = 8.0) -> list[str]:
    a = ev.analysis or {}
    c = ev.cluster or {}
    lines: list[str] = []

    badge = a.get("badge") or "🟡 分析中"
    score = a.get("score")
    res_tag = a.get("resonance_tag") or ""
    score_str = f" ({score:.0f}/100)" if score is not None else ""
    tag_suffix = f" · {res_tag}" if res_tag else ""
    lines.append(f"🎯 *{md(badge + score_str + tag_suffix)}*")

    p_now = a.get("price_now") or c.get("vwap_price")
    p_lo, p_hi = c.get("price_low"), c.get("price_high")
    if p_lo is not None and p_hi is not None:
        lines.append(
            f"📍 {md('强平推送价格区间')}: *{md(f'{_fmt_price(p_lo)} ~ {_fmt_price(p_hi)}')}* "
            f"\\({md('现价 ' + _fmt_price(p_now))}\\)"
        )
    if c.get("cluster_low") is not None:
        lines.append(f"🧱 {md('强平推送密集带')}: *{md(_fmt_cluster(c))}*")

    magnets = a.get("magnets") or {}
    up = magnets.get("upper_short") or {}
    lo = magnets.get("lower_long") or {}
    if magnets:
        lookback_h = magnets.get("lookback_hours")
        lb = f"{lookback_h:.0f}h" if lookback_h is not None else ""
        lines.append(f"🧲 {md('参考磁力带')}{md(f' ({lb})' if lb else '')}:")
        if up.get("available"):
            lines.append(f"• {md('上方空单')}: *{md(_fmt_cluster(up))}*")
        else:
            lines.append(f"• {md('上方空单')}: {md(up.get('reason') or '数据不足')}")
        if lo.get("available"):
            lines.append(f"• {md('下方多单')}: *{md(_fmt_cluster(lo))}*")
        else:
            lines.append(f"• {md('下方多单')}: {md(lo.get('reason') or '数据不足')}")

    precursor = a.get("precursor") or {}
    if precursor:
        pre_score = precursor.get("score")
        pre_text = "不可评估" if pre_score is None else f"{pre_score:.2f} · {precursor['label']}"
        lines.append(f"🌪 {md('前兆')}: *{md(pre_text)}*")
        coverage = precursor.get("coverage")
        if coverage:
            total = len(precursor.get("candidates", []))
            oi_text = f"{coverage['oi_markets']} 个合约" if coverage["oi_markets"] else "缺样"
            detail = (f"前 {precursor['lookback_minutes']:g}m · 现货 {coverage['spot_minutes']} / 合约 "
                      f"{coverage['perp_minutes']} 根收盘 1m · OI {oi_text} · 合约可评分 {coverage['ranked_markets']}/{total}")
            lines.append("   " + md(detail))
        if precursor.get("hint"):
            lines.append("   " + md(precursor["hint"]))

    strongest = precursor.get("strongest")
    if strongest:
        lines.append("   " + md(
            f"前兆最强 {strongest['exchange']} "
            f"{strongest['symbol']} · {strongest['score']:.2f}"
        ))

    spread = a.get("spread") or []
    if spread:
        for key, label in (("first_ts", "交易所事件时间顺序"), ("first_arrival", "VPS 接收时间顺序")):
            ordered = sorted(spread, key=lambda m: m[key])
            start = ordered[0][key]
            first_by_venue = {}
            for market in ordered:
                first_by_venue.setdefault(market["exchange"], market)
            lead = " · ".join(
                f"{m['exchange']} {m['symbol']} +{m[key] - start:.1f}s"
                for m in first_by_venue.values()
            )
            lines.append(f"🕰 {md(label)}: {md(lead)}")

    oi_chg_btc = a.get("oi_change_btc")
    oi_chg_pct = a.get("oi_change_pct")
    oi = a.get("oi_evidence") or {}
    if oi_chg_btc is not None and oi_chg_pct is not None:
        venues = "+".join(dict.fromkeys(m["exchange"] for m in oi.get("markets", [])))
        span = f" · {(oi['end_ts'] - oi['start_ts']) / 60:.1f}m" if oi.get("markets") else ""
        value = f"{oi_chg_btc:+,.0f} BTC ({oi_chg_pct:+.2f}%)"
        lines.append(f"📊 {md('同口径 ΔOI')}: *{md(value)}* {md(venues + span)}")
    elif "oi_evidence" in a:
        lines.append(f"📊 {md('ΔOI 不可比 · 缺少及时同合约样本')}")

    spot_d = a.get("spot_delta_5m")
    perp_d = a.get("perp_delta_5m")
    if spot_d is not None or perp_d is not None:
        spot = fmt_net_usd(spot_d)
        perp = fmt_net_usd(perp_d)
        counts = f" · 分钟样本 {a['spot_bars_5m']}/{a['perp_bars_5m']}" if "spot_bars_5m" in a else ""
        lines.append(f"⚖️ {md('约 5m 主动成交净额')}: {md(f'现货 {spot} · 合约 {perp}' + counts)}")

    basis = a.get("basis_pct")
    fr = a.get("funding_pct")
    gl = a.get("global_ls_usdt")
    cb_p = a.get("cb_premium_pct")
    meta_parts = []
    if cb_p is not None:
        basis_label = "（CoinGlass 口径）" if a.get("cb_premium_basis") else ""
        meta_parts.append(f"CB溢价{basis_label} {cb_p:+.3f}%")
    elif a.get("coinbase_premium_raw_pct") is not None:
        meta_parts.append(f"CB原始 USD/USDT 价差 {a['coinbase_premium_raw_pct']:+.3f}%")
    fx = a.get("usdt_usd_mid")
    if fx is not None and abs(fx - 1.0) >= 0.002:
        meta_parts.append(f"USDT/USD {fx:.5f}")
    if basis is not None:
        meta_parts.append(f"标记−指数 {basis:+.3f}%")
    if a.get("perp_spot_basis_pct") is not None:
        meta_parts.append(f"永续−现货 {a['perp_spot_basis_pct']:+.3f}%")
    if fr is not None:
        meta_parts.append(f"费率 {fr:+.4f}%")
    if gl is not None:
        meta_parts.append(f"散户比 {gl:.2f}")
    if meta_parts:
        lines.append(f"🌡 {md('盘口情绪')}: {md(' · '.join(meta_parts))}")

    intensity = a.get("venue_intensity") or (a.get("open_snapshot") or {}).get("venue_intensity", {})
    multiples = [f"{venue} {data['ratio']:.1f}x" for venue, data in intensity.items()
                 if data["ratio"] is not None]
    if multiples:
        lines.append(f"📈 {md('触发时相对各所基线')}: {md(' · '.join(multiples))}")

    fq = a.get("flush_quality") or {}
    if fq.get("badge"):
        lines.append(f"🧪 {md('出清质量')}: *{md(fq['badge'])}*")
        if fq.get("note"):
            lines.append(f"   {md(fq['note'])}")

    if a.get("advice"):
        lines.append(f"💡 {md(a['advice'])}")
    retest = a.get("retest")
    if retest:
        label = event_retest_label(retest)
        if retest["status"] == "pending" and retest.get("deadline_ts") is not None:
            label += f" · 截至 {_fmt_local_hm(retest['deadline_ts'], tz_offset_hours)}"
        lines.append(f"🔎 {md('收口复测')}: {md(label)}")
    return lines


def msg_event_open(ev: Event, window_s: float, *, tz_offset_hours: float = 8.0) -> str:
    total = ev.total or 1.0
    long_pct = 100.0 * ev.long / total
    short_pct = 100.0 - long_pct
    dom_icon = "📉" if ev.long >= ev.short else "📈"
    trig_tag = "脉冲密度" if ev.trigger_reason == "density" else "金额阈值"
    night_tag = " · 🌙夜间降噪" if ev.is_night_mode else ""

    lines = [
        f"🚨 *{md('BTC 强平脉冲触发')}* \\({md(trig_tag + night_tag)}\\)",
        f"🆔 `{ev.id}`",
        f"🕰 {md('触发 ' + _fmt_local_ts(ev.triggered_at, tz_offset_hours))}",
        "",
        f"💥 {md(f'{int(window_s)} 秒视窗')}: *{md(fmt_usd(ev.trigger_total))}* · {md(f'有 {len(ev.active_secs)} 秒出现强平')}",
        f"{dom_icon} {md(f'多单 {long_pct:.0f}%')} · {md(f'空单 {short_pct:.0f}%')}",
        f"🌐 {md('分所爆仓')}: {md(f'BN {fmt_usd(ev.binance)} · BB {fmt_usd(ev.bybit)} · OKX {fmt_usd(ev.okx)}')}",
        f"🏦 {md('分市场')}: {md(f'USDT {fmt_usd(ev.usdt)} · USDC {fmt_usd(ev.usdc)} · 币本位 {fmt_usd(ev.coinm)}')}",
        "",
        *_format_analysis_lines(ev, tz_offset_hours),
    ]
    return "\n".join(lines)


def msg_event_close(ev: Event, status: str, *, tz_offset_hours: float = 8.0) -> str:
    total = ev.total or 1.0
    long_pct = 100.0 * ev.long / total
    short_pct = 100.0 - long_pct
    head = (
        f"✅ *{md('BTC 强平浪潮平息 (CLOSED)')}*"
        if status == "closed"
        else f"⚠️ *{md('BTC 强平浪潮中断 (INTERRUPTED)')}*"
    )
    lines = [
        head,
        f"🆔 `{ev.id}`",
        f"🕰 {md('触发 ' + _fmt_local_ts(ev.triggered_at, tz_offset_hours))}",
        f"🕰 {md('收口 ' + _fmt_local_ts(ev.closed_at, tz_offset_hours))} · "
        f"{md(f'触发至收口 {max(0.0, ev.closed_at - ev.triggered_at):.0f}s')}",
        "",
        f"💰 {md('观测到的强平')}: *{md(fmt_usd(ev.total))}* \\({md(f'{ev.n} 笔 · 峰值 {fmt_usd(ev.peak)}')}\\)",
        f"⚖️ {md(f'多单 {long_pct:.0f}% · 空单 {short_pct:.0f}%')}",
        f"🌐 {md('分所爆仓')}: {md(f'BN {fmt_usd(ev.binance)} · BB {fmt_usd(ev.bybit)} · OKX {fmt_usd(ev.okx)}')}",
        f"🏦 {md('分市场')}: {md(f'USDT {fmt_usd(ev.usdt)} · USDC {fmt_usd(ev.usdc)} · 币本位 {fmt_usd(ev.coinm)}')}",
        "",
        *_format_analysis_lines(ev, tz_offset_hours),
        "",
        f"🔁 `python btctrace.py --replay {ev.id}`",
    ]
    return "\n".join(lines)


def msg_event_retest(event_id: str, retest: dict) -> str:
    label = event_retest_label(retest)
    price_zone = f"{_fmt_price(retest['cluster_low'])} ~ {_fmt_price(retest['cluster_high'])}"
    return "\n".join((
        f"🔎 *{md('BTC 收口复测 · ' + label)}*",
        f"🆔 `{event_id}` · {md(retest['market'])}",
        md("参考带 " + price_zone + " · 事件极值 " + _fmt_price(retest["extreme"])),
    ))


def msg_bedtime_checkup(r: dict, tz_offset_hours: float = 8.0, is_auto: bool = False) -> str:
    title = "🌙 睡前 BTC「挂树风险」体检" if is_auto else "🩺 BTC 实时「挂树风险」体检"
    pct_str = f"{r['oi_pct_7d']:.0f}% 分位" if r.get("oi_pct_7d") is not None else "暖机样本不足"
    oi_tot = f"{r['oi_total_btc']:,.0f} BTC" if r.get("oi_total_btc") is not None else "—"
    oi_4h = f"{r['oi_4h_pct']:+.2f}%" if r.get("oi_4h_pct") is not None else "—"
    p_4h = f"{r['price_4h_pct']:+.2f}%" if r.get("price_4h_pct") is not None else "—"
    rng_4h = f"{r['range_4h_pct']:.2f}%" if r.get("range_4h_pct") is not None else "—"

    frag_str = f"风险分 {r['fragility_score']:.0f}/100"
    u_fr_str = f"BN {r['usdt_funding_pct']:+.4f}%" if r.get("usdt_funding_pct") is not None else "BN —"
    bb_fr_str = f"BB {r['bybit_funding_pct']:+.4f}%" if r.get("bybit_funding_pct") is not None else "BB —"
    ox_fr_str = f"OKX {r['okx_funding_pct']:+.4f}%" if r.get("okx_funding_pct") is not None else "OKX —"
    u_bs_str = f"基差 {r['usdt_basis_pct']:+.3f}%" if r.get("usdt_basis_pct") is not None else "基差 —"
    g_ls_str = f"散户比 {r['global_ls_usdt']:.2f}" if r.get("global_ls_usdt") is not None else "散户比 —"
    t_ls_str = f"大户比 {r['top_ls_usdt']:.2f}" if r.get("top_ls_usdt") is not None else "大户比 —"

    oi_parts = []
    if r.get("oi_binance_btc") is not None:
        oi_parts.append(f"BN {r['oi_binance_btc']/1000:.1f}k")
    if r.get("oi_bybit_btc") is not None:
        oi_parts.append(f"BB {r['oi_bybit_btc']/1000:.1f}k")
    if r.get("oi_okx_btc") is not None:
        oi_parts.append(f"OKX {r['oi_okx_btc']/1000:.1f}k")
    oi_split_str = " (" + " · ".join(oi_parts) + ")" if oi_parts else ""

    cb_now = r.get("cb_prem_now")
    cb_4h = r.get("cb_prem_4h")
    if cb_now is not None and cb_4h is not None:
        cb_str = f"实时 {cb_now:+.3f}% · 4h均值 {cb_4h:+.3f}%"
    elif cb_now is not None:
        cb_str = f"实时 {cb_now:+.3f}%"
    elif cb_4h is not None:
        cb_str = f"4h均值 {cb_4h:+.3f}%"
    else:
        cb_str = "—"

    lines = [
        f"*{md(title)}*",
        f"⏱ {md(_fmt_local_ts(r['ts'], tz_offset_hours))} · {md('现价')} *{_md_code(_fmt_price(r.get('price_now')))}*",
        "",
        f"🛡 {md('综合结论')}: *{md(r['badge'])}* \\({md(frag_str)}\\)",
        "",
        f"📊 *{md('全网四维体检')}*",
        f"• {md('三所总 OI')}: *{md(oi_tot)}* \\({md(f'7日 {pct_str} · 4h {oi_4h}')}\\){md(oi_split_str)}",
        f"• {md('4h 走势')}: {md(f'涨跌 {p_4h} · 振幅 {rng_4h}')}",
        f"• {md('4h 主动流')}: {md('现货 ' + fmt_usd(r['spot_delta_4h']))} · {md('合约 ' + fmt_usd(r['perp_delta_4h']))}",
        f"• {md('4h 分钟样本覆盖')}: {md('现货 {:.0%} · 合约 {:.0%}'.format(r['spot_coverage'], r['perp_coverage']))}",
        f"• {md('CB 溢价')}: {md(cb_str)}",
        f"• {md('费率/基差')}: {md(u_fr_str)} · {md(bb_fr_str)} · {md(ox_fr_str)} · {md(u_bs_str)}",
        f"• {md('多空情绪')}: {md(g_ls_str)} · {md(t_ls_str)}",
        "",
        f"🔎 *{md('关键风险信号')}*",
    ]
    for f in r["risk_factors"]:
        lines.append(f"  \\- {md(f)}")
    lines.extend(["", f"💡 {md(r['advice'])}"])
    return "\n".join(lines)


def msg_morning_report(r: dict, tz_offset_hours: float = 8.0, is_auto: bool = False) -> str:
    h_str = f"{r['hours']:g}h"
    title = f"☀️ 早安 BTC 夜间复盘 ({h_str}) & 拆对冲指南" if is_auto else f"🌅 BTC 近 {h_str} 复盘 & 拆对冲指南"
    span = f"{_fmt_local_hm(r['start_ts'], tz_offset_hours)} -> {_fmt_local_hm(r['end_ts'], tz_offset_hours)} (UTC+8)"

    p_chg = f"{r['price_change_pct']:+.2f}%" if r.get("price_change_pct") is not None else "—"
    amp = f"{r['range_pct']:.2f}%" if r.get("range_pct") is not None else "—"
    oi_str = (
        f"{r['oi_change_btc']:+,.0f} BTC ({r['oi_change_pct']:+.2f}%)"
        if r.get("oi_change_btc") is not None and r.get("oi_change_pct") is not None
        else "—"
    )

    liq_cnt_str = f"{r['n_liquidations']} 笔 · {r['n_events']} 次脉冲"
    ls_liq_str = (
        f"多单 {fmt_usd(r['long_liq_usd'])} · 空单 {fmt_usd(r['short_liq_usd'])} "
        f"(币本位 {fmt_usd(r['coinm_liq_usd'])})"
    )
    ex_liq_str = (
        f"BN {fmt_usd(r.get('binance_liq_usd', 0.0))} · "
        f"BB {fmt_usd(r.get('bybit_liq_usd', 0.0))} · "
        f"OKX {fmt_usd(r.get('okx_liq_usd', 0.0))}"
    )

    cb_now = r.get("cb_prem_now")
    cb_avg = r.get("cb_prem_avg")
    cb_line = None
    if cb_now is not None or cb_avg is not None:
        now_s = f"现 {cb_now:+.3f}%" if cb_now is not None else "现 —"
        avg_s = f"均值 {cb_avg:+.3f}%" if cb_avg is not None else "均值 —"
        cb_line = f"• {md('CB 溢价')}: {md(f'{now_s} · {avg_s}')}"

    lines = [
        f"*{md(title)}*",
        f"🕰 {md(span)}",
        "",
        f"🧭 {md('夜间定性')}: *{md(r['regime_badge'])}*",
        "",
        f"📈 *{md('价格与杠杆变化')}*",
        f"• {md('价格')}: {md(_fmt_price(r.get('price_open')))} → *{md(_fmt_price(r.get('price_close')))}* \\({md(p_chg)}\\)",
        f"• {md('区间振幅')}: {md(_fmt_price(r.get('price_low')))} ~ {md(_fmt_price(r.get('price_high')))} \\({md(amp)}\\)",
        f"• {md('同口径 ΔOI')}: *{md(oi_str)}*",
        f"• {md('期间主动流')}: {md('现货 ' + fmt_usd(r['spot_delta_usd']))} · {md('合约 ' + fmt_usd(r['perp_delta_usd']))}",
        f"• {md('分钟样本覆盖')}: {md('现货 {:.0%} · 合约 {:.0%}'.format(r['spot_coverage'], r['perp_coverage']))}",
    ]
    if cb_line:
        lines.append(cb_line)
    counts = r.get("retest_counts") or {}
    if counts:
        summary = " · ".join(f"{label} {counts[key]}" for key, label in RETEST_STATUS_LABELS.items()
                             if counts.get(key))
        lines.append(f"• {md('收口复测')}: {md(summary)}")
    coverage = r.get("feed_coverage") or {}
    if coverage:
        coverage_text = " · ".join(f"{venue} {part:.0%}" for venue, part in coverage.items())
        lines.append(f"• {md('各所强平流已记录覆盖')}: {md(coverage_text)}")
    lines.extend([
        "",
        f"💥 *{md('强平分布与昼夜关键位')}*",
        f"• {md('强平总计')}: *{md(fmt_usd(r['total_liq_usd']))}* \\({md(liq_cnt_str)}\\)",
        f"• {md('多空结构')}: {md(ls_liq_str)}",
        f"• {md('分所分布')}: {md(ex_liq_str)}",
        f"• {md('多单强平密集区(支撑参考)')}: {md(_fmt_cluster(r.get('long_cluster')))}",
        f"• {md('空单强平密集区(阻力参考)')}: {md(_fmt_cluster(r.get('short_cluster')))}",
        "",
        f"🔓 {md(r['hedge_hint'])}",
    ])
    return "\n".join(lines)


def msg_status(det: BtcPulseDetector, state: MarketState, now: float | None = None) -> str:
    now_ts = time.time() if now is None else now
    det.window.expire(now_ts)
    eff_min, is_night = det.effective_min_usd(now_ts)
    mode_str = (
        f"🌙 睡眠降噪模式 (x{det.night_mult:g}{' · 静音' if det.night_mute else ''})"
        if is_night
        else "☀️ 日间常规模式"
    )
    uptime = _fmt_duration(now_ts - det.started)
    w = det.window
    flow_5m = state.klines.window_flow(5, now_ts)

    with state._lock:
        p_now = state.current_price()
        view = state.oi_view(now_ts)
        oi_tot, oi_bn, oi_bb, oi_ox = view["total"], view["binance"], view["bybit"], view["okx"]
        oi_pct = state.oi_7d_percentile(oi_tot, now_ts=now_ts)
        quotes = state.quotes_at(now_ts)
        fr, bb_fr, ox_fr = (quotes.get(k) for k in ("usdt_funding_pct", "bybit_funding_pct", "okx_funding_pct"))
        gl, tl = quotes.get("global_ls_usdt"), quotes.get("top_ls_usdt")
    basis = quotes.get("usdt_basis_pct")
    perp_spot = quotes.get("perp_spot_basis_pct")
    cb_prem = quotes.get("coinbase_premium_pct")

    if det.mult <= 0:
        base_str = "已关闭 (mult=0)"
    else:
        healthy, avg_min = det.baseline_evidence(now_ts)
        if not healthy:
            base_str = "覆盖不足，仅完整金额阈值有效"
        elif avg_min is None:
            base_str = f"暖机中 (需 {det.min_base_min}m 有效基线)"
        else:
            trig = det.mult * avg_min * (det.window_s / 60.0)
            base_str = f"{fmt_usd(avg_min)}/m → 基线线 {fmt_usd(trig)}"

    ev_str = det.event.id if det.event else "无"
    oi_parts = []
    if oi_bn is not None:
        oi_parts.append(f"BN {oi_bn/1000:.1f}k")
    if oi_bb is not None:
        oi_parts.append(f"BB {oi_bb/1000:.1f}k")
    if oi_ox is not None:
        oi_parts.append(f"OKX {oi_ox/1000:.1f}k")
    oi_split = f" [{', '.join(oi_parts)}]" if oi_parts else ""
    oi_str = (
        f"{oi_tot:,.0f} BTC" + (f" (7d {oi_pct:.0f}%分位)" if oi_pct is not None else "") + oi_split
        if oi_tot is not None
        else "—"
    )

    fr_parts = []
    if fr is not None:
        fr_parts.append(f"BN {fr:+.4f}%")
    if bb_fr is not None:
        fr_parts.append(f"BB {bb_fr:+.4f}%")
    if ox_fr is not None:
        fr_parts.append(f"OKX {ox_fr:+.4f}%")
    fr_str = " · ".join(fr_parts) if fr_parts else "—"
    cb_str = f"{cb_prem:+.3f}%" if cb_prem is not None else "—"
    feeds = state.feed_health.snapshot()
    coverage_text = []
    for venue, names in liquidation_feeds(det.cfg).items():
        records = [feeds.get(name, {}) for name in names]
        connected = sum(r.get("connected_since") is not None for r in records)
        last_liq = max((r.get("last_liquidation_at", 0.0) for r in records), default=0.0)
        latest = f"最近强平 {_fmt_duration(max(0.0, now_ts - last_liq))}前" if last_liq else "本次运行未收到"
        coverage_text.append(f"{venue} {connected}/{len(names)} · {latest}")
    sample_age = []
    deliveries = det.db.get_settings(prefix="scheduler.delivery.")
    report_status = " · ".join(f"{key.rsplit('.', 1)[-1]} {value}" for key, value in deliveries.items())
    rejected = {f"{venue}/{reason}": count for (venue, reason), count in det.rejected_liqs.items()}
    rejected.update({f"okx/{key}": count for key, count in state.okx_parse_issues.items()})
    for key, title in (("binance_oi", "BN OI"), ("bybit_oi", "BB OI"), ("okx_oi", "OKX OI"),
                       ("coinbase_quote", "CB报价")):
        at = (feeds.get(key) or {}).get("received_at")
        if at is not None:
            sample_age.append(f"{title} {_fmt_duration(max(0.0, now_ts - at))}前")

    safety_str = "🟢 正常"
    if det.collector is not None and hasattr(det.collector, "safety_summary"):
        saf = det.collector.safety_summary(now_ts)
        bn_w = saf.get("binance_weight")
        w_part = f" · BN权重 {bn_w}/2400" if bn_w else ""
        trips = int(saf.get("total_trips") or 0)
        if saf.get("blocked"):
            b_items = ", ".join(
                f"{b['name']}({int(b['blocked_remaining_s'])}s)" for b in saf["blocked"]
            )
            safety_str = f"🟠 退避熔断中: {b_items}{w_part}"
        else:
            safety_str = f"🟢 正常 (熔断 {trips} 次{w_part})"

    lines = [
        f"📊 *{md('BTCTrace 实时面板')}*",
        f"⏱ {md(_fmt_local_ts(now_ts, det.tz_offset))} · {md(mode_str)}",
        "",
        f"₿ *{md('BTC 全网微观快照')}*",
        f"• {md('当前价格')}: *{md(_fmt_price(p_now))}* \\({md('CB溢价（CoinGlass 口径） ' + cb_str)}\\)",
        f"• {md('三所总 OI')}: {md(oi_str)} · {md(str(len(view['legs'])) + ' 条有效合约')}",
        f"• {md('资金费率')}: {md(fr_str)}",
        f"• {md('标记−指数')}: {md(f'{basis:+.3f}%' if basis is not None else '—')}",
        f"• {md('永续−现货')}: {md(f'{perp_spot:+.3f}%' if perp_spot is not None else '—')}",
        f"• {md('5m 主动买卖')}: {md('现货 ' + fmt_usd(flow_5m['spot_delta_usd']))} · {md('合约 ' + fmt_usd(flow_5m['perp_delta_usd']))}",
        f"• {md('散户 / 大户比')}: {md(f'{gl:.2f}' if gl is not None else '—')} / {md(f'{tl:.2f}' if tl is not None else '—')}",
        "",
        f"⚙️ *{md('检测参数')}*" + (md(f" (已自定义 {len(det.overrides)} 项)") if det.overrides else ""),
        f"• {md('当前有效阈值')}: *{md(fmt_usd(eff_min))}* \\({md(f'日间基础 {fmt_usd(det.min_total)} · 平息线 {fmt_usd(det.end_usd_for(is_night))}')}\\)",
        f"• {md('规则摘要')}: {md(msg_rule_summary(det.cfg['detection'], det.cfg['schedule']))}",
        f"• {md('定时安排')}: {md(f'睡前 {det.bedtime_time} · 晨报 {det.morning_time} (回看 {det.lookback_hours:g}h)')}",
        f"• {md('收口复测')}: {md(fmt_param_value('retest_minutes', det.get_params()['retest_minutes']))}",
        "",
        f"📡 *{md('运行与护盾概览')}*",
        f"• {md('运行时长')}: `{_md_code(uptime)}` · {md('强平消息')}: `{det.msg_count}`",
        f"• {md('最近检测')}: {md(_fmt_local_hm(det.last_tick, det.tz_offset) if det.last_tick else '等待首轮')}",
        f"• {md('报告投递')}: {md(report_status or '暂无记录')}",
        f"• {md('采集诊断')}: {md(' · '.join(f'{k} {v}' for k, v in rejected.items()) or '0')}",
        f"• {md('资源占用')}: {md(format_process_stats())}",
        f"• {md('安全护盾')}: {md(safety_str)}",
        f"• {md('强平流连接')}: {md(' ｜ '.join(coverage_text))}",
        f"• {md('最近 REST 样本')}: {md(' · '.join(sample_age) or '—')}",
        f"• {md('当前视窗')}: *{md(fmt_usd(w.total))}* \\({md(f'{w.active_seconds}s 活跃')}\\)",
        f"• {md('基线状态')}: {md(base_str)}",
        f"• {md('进行中事件')}: `{_md_code(ev_str)}`",
        "",
        f"_{md('发送 /check 挂树体检 · /night 拆对冲复盘 · /help 指令说明')}_",
    ]
    return "\n".join(lines)


def msg_recent_events(db: Database, tz_offset_hours: float = 8.0, limit: int = 5) -> str:
    rows = db.list_events(limit)
    if not rows:
        return f"📭 {md('暂未记录到 BTC 强平脉冲事件。')}"
    lines = [f"📜 *{md(f'最近 {len(rows)} 次 BTC 强平事件')}*", ""]
    for r in rows:
        t_str = local_dt(r["started_at"], tz_offset_hours).strftime("%m-%d %H:%M")
        sc = f"{r['exhaustion_score']:.0f}分" if r["exhaustion_score"] is not None else "—"
        verdict = {"reversal_watch": "🟢出清", "trend_danger": "🔴禁区", "neutral": "🟡中性"}.get(
            r["verdict"] or "", "⚪"
        )
        side = "多爆" if r["dominant_side"] == "LONG" else "空爆"
        c_str = (
            f" · 密集 {_fmt_price(r['cluster_low'])}~{_fmt_price(r['cluster_high'])}"
            if r["cluster_low"] is not None
            else ""
        )
        lines.append(
            f"• `{_md_code(r['id'])}` \\({md(t_str)}\\) {md(verdict)} {md(sc)} · {md(side)} *{md(fmt_usd(r['total_usd'] or 0))}*{md(c_str)}"
        )
    return "\n".join(lines)


def msg_readme() -> str:
    lines = [
        f"⚡ *{md('BTCTrace v2 功能简介')}*",
        md("专注 BTC 四大交易所共振强平脉冲、接针衰竭度与过夜风控雷达（纯公开数据、免 API Key）。"),
        "",
        f"1️⃣ *{md('四所全网纯净监控（零山寨杂音）')}*",
        f"• {md('强平流：同步直连 Binance (U本位/币本位) + Bybit (Linear/Inverse) + OKX (USDT/USD/USDC 永续)')}",
        f"• {md('微观流：对比 Coinbase 美盘现货溢价、三所总持仓 OI (7日分位)、各所费率、1m 现货/合约主动流与散户/大户多空比')}",
        f"• {md('IP 安全护盾：自带单实例文件锁、域名级限速桶、Binance 权重刹车、429/50011/10006 递增熔断，彻底保护公网 IP')}",
        "",
        f"2️⃣ *{md('盘中接针衰竭评分（0~100分，服务左侧 A / 避坑 B）')}*",
        f"• {md('综合全网同口径 ΔOI 去杠杆 (35) + 现货承接/基差与 CB 溢价 (30) + 币本位成色 (20) + 情绪极值 (15)，并标出强平密集带与跨所共振标记：')}",
        f"• {md('🟢 左侧关注 (≥65分)：全网 OI 实质下降且现货承接/CB 正溢价，适合关注密集区企稳后的左侧博弈')}",
        f"• {md('🟡 中性观察：证据尚不充分，建议等二次回踩确认')}",
        f"• {md('🔴 左侧禁区：爆仓同时全网 OI 逆势增仓或美盘负溢价出货，严禁盲目接飞刀')}",
        f"• {md('🧲 参考磁力带：历史多空强平分侧聚类（上方空单 / 下方多单），与本针密集带分开展示')}",
        f"• {md('🌪 前兆分：触发前暖机强度；收口另给出清质量（真出清 / 假出清 / 中途转向）')}",
        "",
        f"3️⃣ *{md('过夜风控与拆对冲闭环（UTC+8 作息）')}*",
        f"• `/check` \\({md('01:00 自动推送')}\\): {md('睡前「挂树风险」体检，结合三所 7d OI 分位、CB 溢价趋势与散户拥挤度，提示空仓还是留对冲')}",
        f"• {md('01:30–07:00 睡眠降噪：自动把触发门槛提高 (默认 x3)，过滤小波动不打扰休息')}",
        f"• `/night` \\({md('07:00 自动推送')}\\): {md('夜间 6h 复盘与拆对冲指南，汇总三所爆仓分布与 CB 溢价，并给出夜间多/空强平密集区作为日内参考位')}",
        "",
        f"4️⃣ *{md('常用指令')}*",
        f"• `/check` {md('体检')} · `/night` {md('复盘')} · `/status` {md('实时面板与护盾')} · `/events` {md('近期事件')}",
        f"• `/set` {md('动态改阈值')} · `/reset` {md('恢复默认')} · `/help` {md('参数详情')}",
    ]
    return "\n".join(lines)


def msg_help() -> str:
    lines = [
        f"🧭 *{md('BTCTrace 指令说明')}*",
        "",
        f"• `/readme` — {md('查看 BTCTrace 核心功能与评分规则简介')}",
        f"• `/check` — {md('立即执行睡前/当前「挂树风险体检」(0~100分)')}",
        f"• `/night [小时]` — {md('生成夜间复盘与拆对冲指南 (默认近 6h，可传如 /night 8)')}",
        f"• `/status` — {md('查看 BTC 实时微观指标、日夜模式与阈值')}",
        f"• `/events` — {md('查看最近 5 次强平脉冲与密集区')}",
        f"• `/set <参数> <数值>` — {md('动态调参 (立即生效并持久化)')}",
        f"• `/reset [参数]` — {md('恢复 config.yaml 默认参数')}",
        "",
        f"⚙️ *{md('常用可调参数 (括号为简写)')}*",
    ]
    for s in PARAM_SPECS:
        aliases = ", ".join(s.aliases[:2])
        lines.append(
            f"• `{_md_code(s.key)}` \\(`{_md_code(aliases)}`\\): {md(s.label)} · {md('例')} `{_md_code(s.example)}`"
        )
    lines.extend([
        "",
        f"💡 *{md('常用调参示例')}*",
        "• `/set usd 350k night_mult 3x`",
        "• `/set bedtime 01:00 morning 07:00 sleep 01:30-07:00`",
        "• `/set density 8 mult 0`",
        "• `/set retest 15` 或 `/reset retest`",
        "• `/reset usd` 或 `/reset`",
    ])
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Telegram 指令路由器
# --------------------------------------------------------------------------
def handle_telegram_command(
    det: BtcPulseDetector,
    text: str,
    chat_id: str,
    bot_username: str | None = None,
    now: float | None = None,
) -> str | None:
    stripped = text.strip()
    if not stripped.startswith("/"):
        return None
    parts = stripped.split(None, 1)
    head = parts[0]
    args_str = parts[1].strip() if len(parts) > 1 else ""

    cmd_raw, _, target = head.partition("@")
    if target and bot_username and target.lower() != bot_username.lower():
        return None
    cmd = cmd_raw.lower()

    if cmd in ("/help", "/start"):
        return msg_help()
    if cmd in ("/readme", "/about"):
        return msg_readme()
    if cmd in ("/status", "/get", "/config", "/thresholds"):
        return msg_status(det, det.state, now=now)
    if cmd in ("/check", "/bedtime", "/risk"):
        rep = build_bedtime_checkup(det.state, det.db, det.cfg, now_ts=now)
        return msg_bedtime_checkup(rep, tz_offset_hours=det.tz_offset, is_auto=False)
    if cmd in ("/night", "/morning", "/overnight"):
        hours: float | None = None
        if args_str:
            tok = args_str.split()[0].lower().rstrip("h小时")
            try:
                hours = float(tok)
                if not (0.5 <= hours <= 48.0):
                    raise ValueError
            except ValueError:
                return f"❌ {md('小时数须在 0.5 ~ 48 之间，例: /night 或 /night 8')}"
        rep = build_morning_report(det.state, det.db, det.cfg, hours=hours, now_ts=now)
        return msg_morning_report(rep, tz_offset_hours=det.tz_offset, is_auto=False)
    if cmd in ("/events", "/history"):
        n = 5
        if args_str:
            try:
                n = max(1, min(15, int(args_str.split()[0])))
            except ValueError:
                n = 5
        return msg_recent_events(det.db, tz_offset_hours=det.tz_offset, limit=n)

    if cmd == "/threshold":
        if not args_str:
            return msg_status(det, det.state, now=now)
        cmd = "/set"

    if cmd == "/set":
        if not args_str:
            return "\n".join([
                f"ℹ️ *{md('用法')}:* `/set <参数> <数值> ...`",
                f"{md('示例')}: `/set usd 400k night_mult 2.5x`",
                f"{md('当前规则')}: {md(msg_rule_summary(det.cfg['detection'], det.cfg['schedule']))}",
                md("发送 /help 查看所有参数名与格式。"),
            ])
        try:
            updates = parse_set_args(args_str)
            changes = det.apply_params(updates, persist=True, now=now)
        except ValueError as e:
            return "\n".join([
                f"❌ *{md('参数错误')}*: {md(str(e))}",
                md("发送 /help 查看支持的参数与示例。"),
            ])
        lines = [f"✅ *{md('BTCTrace 参数已更新 (立即生效并已保存)')}*"]
        for k, (old, new) in changes.items():
            lines.append(
                f"• `{_md_code(k)}`: {md(fmt_param_value(k, old))} → *{md(fmt_param_value(k, new))}*"
            )
        lines.append("")
        lines.append(f"⚙️ {md('当前规则')}: {md(msg_rule_summary(det.cfg['detection'], det.cfg['schedule']))}")
        return "\n".join(lines)

    if cmd == "/reset":
        try:
            arg_low = args_str.lower()
            if not args_str or arg_low == "all":
                changes = det.reset_params(keys=None, persist=True, now=now)
            else:
                specs = [resolve_param_key(tok) for tok in args_str.split()]
                changes = det.reset_params(keys=[s.key for s in specs], persist=True, now=now)
        except ValueError as e:
            return f"❌ *{md('参数错误')}*: {md(str(e))}"
        changed_items = [(k, old, new) for k, (old, new) in changes.items() if old != new]
        if not changed_items:
            lines = [f"ℹ️ {md('指定参数已处于 config.yaml 默认值，无需更改。')}"]
        else:
            lines = [f"♻️ *{md('已恢复 config.yaml 默认参数')}*"]
            for k, old, new in changed_items:
                lines.append(
                    f"• `{_md_code(k)}`: {md(fmt_param_value(k, old))} → *{md(fmt_param_value(k, new))}*"
                )
        lines.append("")
        lines.append(f"⚙️ {md('当前规则')}: {md(msg_rule_summary(det.cfg['detection'], det.cfg['schedule']))}")
        return "\n".join(lines)

    if not str(chat_id).startswith("-") or target:
        return md("❓ 未知指令，发送 /help 查看可用指令。")
    return None
