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
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from analyzer import (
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
    local_dt,
    parse_set_args,
    resolve_param_key,
    retired_param_name,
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


def _bj_time(ts: float) -> str:
    return local_dt(ts, 8).strftime("%Y-%m-%d %H:%M:%S")


def _shift_clock(clock, shift_hours: float) -> str:
    if ":" not in str(clock):
        return "关闭"
    hour, minute = map(int, clock.split(":"))
    minutes = (hour * 60 + minute + round(shift_hours * 60)) % 1440
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def _event_id(event_id: str) -> str:
    return f"🆔 ID `{_md_code(event_id)}`"


def _bj_hm(ts: float) -> str:
    return local_dt(ts, 8).strftime("%H:%M")


def _reading_same(left, right, spec: str) -> bool:
    if left is None or right is None:
        return False
    try:
        return format(float(left), spec) == format(float(right), spec)
    except (TypeError, ValueError):
        return False


def _fmt_event_band(band: dict) -> str:
    low, high = band["cluster_low"], band["cluster_high"]
    span = _fmt_price(low) if abs(high - low) < 1.0 else f"{_fmt_price(low)}～{_fmt_price(high)}"
    return f"{span} · {fmt_usd(band.get('cluster_usd') or 0.0)}"


def _without_repeated_flow(note: str) -> str:
    parts = [part.strip() for part in str(note).split("·")]
    kept = [part for part in parts if part and "5m" not in part]
    return " · ".join(kept)


def _fmt_cluster(cluster: dict | None, share_of: str = "事件金额") -> str:
    if not cluster or cluster.get("cluster_low") is None:
        return "—"
    lo = cluster["cluster_low"]
    hi = cluster["cluster_high"]
    usd = cluster.get("cluster_usd") or 0.0
    sh = cluster.get("cluster_share_pct") or 0.0
    if abs(hi - lo) < 1.0:
        return f"{_fmt_price(lo)} ({fmt_usd(usd)}, 占{share_of} {sh:.0f}%)"
    return f"{_fmt_price(lo)} ~ {_fmt_price(hi)} ({fmt_usd(usd)}, 占{share_of} {sh:.0f}%)"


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
    {"command": "check", "description": "BTC 即时风险体检"},
    {"command": "night", "description": "按指定时长复盘 BTC（例 /night 8）"},
    {"command": "status", "description": "查看 BTC 实时指标与当前检测阈值"},
    {"command": "events", "description": "查询近期 BTC 强平事件（1～15 次）"},
    {"command": "set", "description": "修改阈值，例: /set usd 400k bedtime 01:00"},
    {"command": "reset", "description": "恢复指定参数；不带参数恢复全部"},
    {"command": "restart", "description": "清除启动限额并重新启动"},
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
def msg_rule_summary(d: dict, sch: dict | None = None) -> str:
    amount = float(d["min_total_usd"])
    mult = float(d["baseline_multiplier"])
    seconds = int(d["min_active_seconds"])
    full = f"完整金额路径 ≥ {fmt_usd(amount)}"
    density = "密度路径关闭"
    if seconds:
        density = f"密度路径 ≥ {fmt_usd(amount / 2)}，且至少 {seconds} 个活跃秒"
    if mult > 0:
        full += f"（有基线时 ≥ {mult:g} 倍基线）"
        if seconds:
            density += f"（有基线时 ≥ {mult / 2:g} 倍基线）"
    lines = [f"{d['window_seconds']:g} 秒窗", full, density]
    lines.append(f"覆盖不足时仅走完整金额路径；低于平息线满 {d['quiet_seconds']:g} 秒结束")
    return "\n".join(lines)


def msg_interrupted(count: int) -> str:
    return "\n".join([
        "⚠️ *未收口事件已中断*",
        md(f"{_bj_time(time.time())} 北京时间（UTC+8）"),
        md(f"上次有 {count} 个事件因进程中断结束"),
        "/events 查看这些事件",
    ])


def command_verb(text: str) -> str:
    stripped = text.strip()
    if not stripped.startswith("/"):
        return ""
    return stripped.split(None, 1)[0].partition("@")[0].lower()


def msg_restart_ack() -> str:
    return "\n".join([
        "♻️ *正在重新启动*",
        "已清除启动限额。进程退出后会重新拉起，并恢复交易所连接。",
    ])


def msg_paused_hint() -> str:
    return "\n".join([
        "当前已暂停交易所连接。",
        "发送 /restart 会清除限额并重新启动。",
    ])


def msg_start_held(recent: int, window_s: float, *, commands: bool = True) -> str:
    minutes = max(1, int(round(window_s / 60)))
    action = "发送 /restart 会清除限额并重新启动。" if commands else "当前命令通道关闭，需在服务器上结束该进程后再启动。"
    return "\n".join([
        "🛑 *连续启动已暂停*",
        md(f"{_bj_time(time.time())} 北京时间（UTC+8）"),
        md(f"{minutes} 分钟内已启动 {recent} 次，本次不再请求交易所"),
        action,
    ])


def msg_start(
    cfg: dict,
    stale: int = 0,
    overridden: set[str] | None = None,
    commands_enabled: bool = False,
    warmup: dict | None = None,
) -> str:
    sch = cfg["schedule"]
    offset = float(sch.get("tz_offset_hours", 8))
    lines = ["🚀 *BTCTrace v2 已启动*", md(f"{_bj_time(time.time())} 北京时间（UTC+8）"),
             "Binance U 本位行情已连接"]
    if stale:
        lines.append(md(f"上次有 {stale} 个事件因进程中断结束"))
    if warmup and warmup.get("errors"):
        lines.append("部分历史样本预热失败")
    bed = _shift_clock(sch["bedtime_report_time"], 8 - offset)
    morning = _shift_clock(sch["morning_report_time"], 8 - offset)
    lines.append(md(f"定时安排 · 体检 {bed} ｜ 晨报 {morning}"))
    if overridden:
        lines.append(md(f"已加载 {len(overridden)} 项自定义参数"))
    if commands_enabled:
        lines.extend(["/status 查看运行状态", "/help 查看指令"])
    return "\n".join(lines)


def msg_safety_alert(exchange_name: str, pause_s: float, reason: str) -> str:
    now = time.time()
    channel, affected = {
        "binance-fapi": ("Binance U 本位", "持仓、费率或多空比"),
        "binance-dapi": ("Binance 币本位", "持仓或费率"),
        "binance-spot": ("Binance 现货", "现货价差参照"),
        "bybit": ("Bybit", "持仓或费率"),
        "okx": ("OKX", "持仓或费率"),
        "coinbase": ("Coinbase", "现货溢价"),
    }.get(exchange_name, (exchange_name, "通道指标"))
    return "\n".join(["🛡 *BTC 数据通道告警*", md(f"{_bj_time(now)} 北京时间（UTC+8）"),
                      md(f"{channel} REST 连续受限，{affected}可能延迟。"),
                      md(f"原因 · {reason[:160]}"), md(f"预计最早重试 · {_bj_time(now + pause_s)}"),
                      "/status 查看当前通道状态"])


def _venue_amounts(ev: Event) -> str:
    amounts = (("BN", ev.binance), ("BB", ev.bybit), ("OKX", ev.okx))
    observed = sorted(((name, usd) for name, usd in amounts if usd > 0),
                      key=lambda item: item[1], reverse=True)
    if not observed:
        return "🏛 分所金额：无可用记录"
    values = " · ".join(f"{name} {fmt_usd(usd)}" for name, usd in observed)
    return md(f"🏛 {values}")


def _event_distribution(ev: Event) -> list[str]:
    lines = []
    if ev.total:
        lines.append(md(f"⚖️ 强平金额占比：多单 {ev.long / ev.total:.0%} · 空单 {ev.short / ev.total:.0%}"))
    lines.append(_venue_amounts(ev))
    return lines


def _event_analysis_lines(ev: Event, *, opening: bool) -> list[str]:
    a = ev.analysis or {}
    lines = []
    if a.get("score") is not None:
        badge = a.get("badge") or "强平衰竭"
        score = f"{a['score']:.1f}/100"
        lines.append(f"*{md(badge)}* · {md(score)}")
        if a.get("advice"):
            lines.append(md(a["advice"]))
    magnets = a.get("magnets") or {}
    if magnets:
        hours = magnets.get("lookback_hours")
        prefix = f"事件前 {hours:g}h" if hours is not None else "事件前"
        for key, side in (("upper_short", "上方空单"), ("lower_long", "下方多单")):
            band = magnets.get(key) or {}
            if band.get("available") and band.get("cluster_low") is not None:
                detail = _fmt_event_band(band)
            else:
                detail = "样本不足"
            lines.append(md(f"🧲 {prefix} {side}：{detail}"))
    if opening:
        precursor = a.get("precursor") or {}
        if precursor:
            pre_score = precursor.get("score")
            strength = {"强铺垫": "强", "中等铺垫": "中等", "偏弱铺垫": "弱"}.get(precursor.get("label"))
            window = precursor.get("lookback_minutes")
            period = f"前 {window:g} 分钟" if window is not None else "前"
            rating = "不可评估" if pre_score is None else f"{pre_score:.2f}/1" + (f"（{strength}）" if strength else "")
            lines.append(f"🌪 {md('前兆（首笔强平' + period + '）')}：*{md(rating)}*")
    else:
        oi_chg_btc = a.get("oi_change_btc")
        oi_chg_pct = a.get("oi_change_pct")
        oi = a.get("oi_evidence") or {}
        if oi_chg_btc is not None and oi_chg_pct is not None:
            venues = "+".join(dict.fromkeys(m["exchange"] for m in oi.get("markets", [])))
            span = f" · {(oi['end_ts'] - oi['start_ts']) / 60:.1f}m" if oi.get("start_ts") is not None and oi.get("end_ts") is not None else ""
            value = f"{oi_chg_btc:+,.0f} BTC ({oi_chg_pct:+.2f}%)"
            lines.append(f"📊 {md('同口径 ΔOI')}：*{md(value)}* {md(venues + span)}")
        elif "oi_evidence" in a:
            lines.append(f"📊 {md('ΔOI 不可比 · 缺少及时同合约样本')}")

        spot_d = a.get("spot_delta_5m")
        perp_d = a.get("perp_delta_5m")
        if spot_d is not None or perp_d is not None:
            spot = fmt_net_usd(spot_d)
            perp = fmt_net_usd(perp_d)
            lines.append(md(f"⚖️ Binance 约 5 分钟主动成交：现货{spot} · 合约{perp}"))
            if "spot_bars_5m" in a and "perp_bars_5m" in a:
                lines.append(md(f"🔬 成交分钟样本：现货 {a['spot_bars_5m']} · 合约 {a['perp_bars_5m']}"))

    fr = a.get("funding_pct")
    gl = a.get("global_ls_usdt")
    opened = a.get("open_snapshot") or {}
    if not opening:
        cb_p = a.get("cb_premium_pct")
        if cb_p is not None:
            basis_label = "（CoinGlass 口径）" if a.get("cb_premium_basis") else ""
            lines.append(md(f"🌡 Coinbase 溢价{basis_label}：{cb_p:+.3f}%"))
        elif a.get("coinbase_premium_raw_pct") is not None:
            lines.append(md(f"🌡 Coinbase 原始 USD/USDT 价差：{a['coinbase_premium_raw_pct']:+.3f}%"))
    fx = a.get("usdt_usd_mid")
    if fx is not None and abs(fx - 1.0) >= 0.002:
        lines.append(md(f"🌡 USDT/USD：{fx:.5f}"))
    if fr is not None and (opening or not _reading_same(opened.get("funding_pct"), fr, "+.4f")):
        lines.append(md(f"🌡 Binance BTCUSDT 永续资金费率：{fr:+.4f}%"))
    if gl is not None and (opening or not _reading_same(opened.get("global_ls_usdt"), gl, ".2f")):
        lines.append(md(f"⚖️ Binance 账户多空比：{gl:.2f}"))

    return lines


def msg_event_open(ev: Event, window_s: float, *, tz_offset_hours: float = 8.0) -> str:
    density = ev.trigger_reason == "density"
    path = "密度路径" if density else "完整金额路径"
    lines = [
        f"🚨 *BTC 强平脉冲触发*（{path}）",
        md(f"🕰 触发：{_bj_time(ev.triggered_at)} 北京时间"), "",
        f"💥 {md(f'{window_s:g} 秒视窗')}：*{md(fmt_usd(ev.trigger_total))}*",
        *_event_distribution(ev), "",
        *_event_analysis_lines(ev, opening=True),
    ]
    lines.extend(["", _event_id(ev.id)])
    return "\n".join(lines)


def _close_judgement_lines(ev: Event, *, closed: bool) -> list[str]:
    lines = []
    quality = ev.analysis.get("flush_quality") or {}
    if closed and quality.get("badge"):
        lines.append("🧪 出清评估：*" + md(quality["badge"]) + "*")
        start_oi = quality.get("open_oi_change_pct")
        end_oi = quality.get("close_oi_change_pct")
        if quality.get("oi_basis") == "unaligned":
            lines.append(md(quality.get("note") or "开仓与收口的合约样本不一致"))
        elif start_oi is not None and end_oi is not None:
            lines.append(md(f"📊 持仓较事件前基准：触发 {start_oi:+.2f}% → 收口 {end_oi:+.2f}%"))
        else:
            note = _without_repeated_flow(quality.get("note") or "")
            if note:
                lines.append(md(note))
    retest = ev.analysis.get("retest") or {}
    if retest.get("status") == "pending" and retest.get("deadline_ts") is not None:
        lines.append(md(f"🔎 复测至 {_bj_hm(retest['deadline_ts'])}，守住、受阻或越过远边会再通知。"))
    else:
        lines.append(md("🔎 " + (event_retest_label(retest) if retest else "本次未安排复测")))
    return lines


def msg_event_close(ev: Event, status: str, *, tz_offset_hours: float = 8.0, window_s: float = 60) -> str:
    closed = status == "closed"
    title = "✅ *BTC 强平浪潮平息（CLOSED）*" if closed else "⚠️ *BTC 强平监测中断（INTERRUPTED）*"
    end_label = "收口" if closed else "中断"
    duration = ev.closed_at - ev.triggered_at
    added = ev.total - ev.trigger_total
    added_text = f"+{fmt_usd(added)}" if added >= 0 else fmt_usd(added)
    lines = [
        title, md(f"🕰 触发：{_bj_time(ev.triggered_at)} 北京时间"),
        md(f"🕰 {end_label}：{_bj_time(ev.closed_at)} · 触发至{end_label} {duration:.0f}s"), "",
        f"💰 *{md(f'累计 {fmt_usd(ev.total)} · {ev.n} 条记录 · 较触发 {added_text}')}*",
        md(f"📈 {window_s:g} 秒窗口最高 {fmt_usd(ev.peak)}"),
        *_event_distribution(ev),
        "",
        *_close_judgement_lines(ev, closed=closed),
        "",
        *_event_analysis_lines(ev, opening=False),
        "",
        _event_id(ev.id),
    ]
    return "\n".join(lines)


def msg_event_retest(event_id: str, retest: dict, *, triggered_at: float | None = None) -> str:
    del triggered_at
    lines = [f"🔎 *{md('收口复测 · ' + event_retest_label(retest))}*"]
    if retest.get("side") in ("LONG", "SHORT") and retest.get("cluster_low") is not None:
        side = "多单" if retest["side"] == "LONG" else "空单"
        edge = "低点" if side == "多单" else "高点"
        lines.extend([
            md(f"🧱 {side}带 {_fmt_price(retest['cluster_low'])}～{_fmt_price(retest['cluster_high'])}"),
            md(f"📍 参考{edge} {_fmt_price(retest['extreme'])}"),
        ])
        bars = retest.get("bars") or []
        result_ts = retest.get("result_ts")
        if bars and result_ts is not None and bars[-1].get("end_ts") == result_ts:
            bar = bars[-1]
            touch = bar.get("low" if side == "多单" else "high")
            if touch is not None and bar.get("close") is not None:
                lines.append(md(
                    f"🕯 {_bj_hm(result_ts)} 北京时间 · {edge} {_fmt_price(touch)} · 收盘 {_fmt_price(bar['close'])}"
                ))
    elif retest.get("result_ts") is not None:
        lines.append(md(f"🕯 {_bj_hm(retest['result_ts'])} 北京时间"))
    lines.extend(["", _event_id(event_id)])
    return "\n".join(lines)


def _report_metrics(icon_label: str, report: dict, fields: tuple) -> list[str]:
    values = [f"{name} {report[key]:{spec}}{unit}" for key, name, spec, unit in fields
              if report.get(key) is not None]
    return [md(icon_label + "：" + " · ".join(values))] if values else []


def msg_bedtime_checkup(r: dict, tz_offset_hours: float = 8.0, is_auto: bool = False) -> str:
    title = "🌙 BTC 睡前风险体检" if is_auto else "🩺 BTC 即时风险体检"
    rating = r["badge"]
    insufficient = r["risk_level"] == "insufficient"
    if not insufficient:
        rating += f" · 风险分 {r['fragility_score']:.0f}/100"
    lines = [
        f"*{md(title)}*", md(f"🕒 {_bj_time(r['ts'])} 北京时间（UTC+8）"),
        md(f"₿ 当前参考价：{_fmt_price(r['price_now'])}"), f"*{md(rating)}*", "",
    ]
    metrics = []
    if r.get("price_4h_pct") is not None:
        metrics.append(f"涨跌 {r['price_4h_pct']:+.2f}%")
    if r.get("range_4h_pct") is not None:
        metrics.append(f"振幅 {r['range_4h_pct']:.2f}%")
    if metrics:
        lines.append(md("📈 近 4h 行情：" + " · ".join(metrics)))
    if r.get("oi_total_btc") is not None:
        oi = f"📊 有效合约持仓：{r['oi_total_btc']:,.0f} BTC"
        if r.get("oi_pct_7d") is not None:
            oi += f" · 近 7 天第 {r['oi_pct_7d']:.0f} 百分位"
        if r.get("oi_4h_pct") is not None:
            oi += f" · 4h 变化 {r['oi_4h_pct']:+.2f}%"
        lines.append(md(oi))
    lines.extend(_report_metrics("🏛 分所持仓（BTC）", r, (
        ("oi_binance_btc", "Binance", ",.0f", ""), ("oi_bybit_btc", "Bybit", ",.0f", ""),
        ("oi_okx_btc", "OKX", ",.0f", ""))))
    flows = [f"{label}{fmt_net_usd(r.get(key + '_delta_4h') if r.get(key + '_coverage') else None)}"
             for key, label in (("spot", "现货"), ("perp", "合约"))]
    lines.append(md("🌊 4h 主动成交：" + " · ".join(flows)))
    lines.extend(_report_metrics("🔬 分钟样本覆盖", r, (
        ("spot_coverage", "现货", ".0%", ""), ("perp_coverage", "合约", ".0%", ""))))
    lines.extend(_report_metrics("🌡 Coinbase 现货溢价", r, (
        ("cb_prem_now", "当前", "+.3f", "%"), ("cb_prem_4h", "4h 均值", "+.3f", "%"))))
    lines.extend(_report_metrics("💱 资金费率", r, (
        ("usdt_funding_pct", "Binance", "+.4f", "%"), ("bybit_funding_pct", "Bybit", "+.4f", "%"),
        ("okx_funding_pct", "OKX", "+.4f", "%"))))
    lines.extend(_report_metrics("⚖️ Binance 多空比", r, (
        ("global_ls_usdt", "全体账户", ".2f", ""), ("top_ls_usdt", "大户持仓", ".2f", ""))))
    lines.append("")
    lines.append("*🔍 " + ("样本缺口" if insufficient else "风险依据") + "*")
    lines.extend(md("• " + factor) for factor in r["risk_factors"])
    if not insufficient:
        lines.extend(["", md("💡 " + r["advice"])])
    return "\n".join(lines)


def _event_history(row, *, as_of: float | None = None) -> str:
    try:
        analysis = json.loads(row["analysis_json"] or "{}")
    except (ValueError, TypeError):
        analysis = {}
    if not isinstance(analysis, dict):
        analysis = {}
    trigger = (analysis.get("event_times") or {}).get("trigger_ts")
    stamp = f"{_bj_time(trigger)} 触发" if trigger else f"{_bj_time(row['started_at'])} 首笔"
    side = {"LONG": "多单", "SHORT": "空单"}.get(row["dominant_side"], "方向未知")
    state = {"open": "进行中", "closed": "已结束", "interrupted": "中断"}.get(row["status"], "状态未知")
    retest = analysis.get("retest") or {}
    cutoff = time.time() if as_of is None else as_of
    if retest.get("status") and (retest.get("result_ts") or 0) <= cutoff:
        deadline = retest.get("deadline_ts")
        if retest["status"] == "pending" and deadline and deadline <= cutoff and not retest.get("missing_minutes"):
            state += " · 观察窗已结束，结果待核实"
        else:
            state += " · " + event_retest_label(retest)
    amount = fmt_usd(row["total_usd"]) if row["total_usd"] is not None else "金额缺样"
    return md(f"{stamp} · {side} {amount} · {state}")


def msg_morning_report(r: dict, tz_offset_hours: float = 8.0, is_auto: bool = False) -> str:
    title = "☀️ BTC 晨间复盘" if is_auto else "📋 BTC 区间复盘"
    title += f" · {r['hours']:g}h"
    change = r.get("price_change_pct")
    pct = f"{change:+.2f}%" if change is not None else "涨幅缺样"
    start, end = _bj_time(r["start_ts"]), _bj_time(r["end_ts"])
    until = end[11:] if start[:10] == end[:10] else end
    lines = [f"*{md(title)}*", md(f"🕒 {start} 至 {until}（北京时间 UTC+8）"), "",
             f"🧭 *{md(r['regime_badge'])}*",
             md(f"📈 起止价：{_fmt_price(r['price_open'])} → {_fmt_price(r['price_close'])}（{pct}）")]
    if r["regime"] == "insufficient":
        lines.append(md(r["hedge_hint"]))
    if r.get("price_low") is not None and r.get("price_high") is not None:
        amplitude = f" · 振幅 {r['range_pct']:.2f}%" if r.get("range_pct") is not None else ""
        lines.append(md(f"↕️ 价格区间：{_fmt_price(r['price_low'])}～{_fmt_price(r['price_high'])}" + amplitude))
    oi = r.get("oi_change_btc")
    if oi is not None and r.get("oi_change_pct") is not None:
        lines.append(md(f"📊 可比合约持仓变化：{oi:+,.0f} BTC（{r['oi_change_pct']:+.2f}%）"))
    else:
        lines.append("📊 可比合约持仓变化：缺样")
    flows = [f"{label}{fmt_net_usd(r[key + '_delta_usd'] if r[key + '_coverage'] else None)}"
             for key, label in (("spot", "现货"), ("perp", "合约"))]
    lines.append(md("🌊 主动成交净额：" + " · ".join(flows)))
    lines.extend(_report_metrics("🌡 Coinbase 现货溢价", r, (
        ("cb_prem_now", "当前", "+.3f", "%"), ("cb_prem_avg", "窗口均值", "+.3f", "%"))))
    lines.append(md("🔬 分钟样本覆盖：现货 {spot_coverage:.0%} · 合约 {perp_coverage:.0%}".format(**r)))
    lines.append("")
    lines.append(md(f"💥 已观测强平：{fmt_usd(r['total_liq_usd'])} · {r['n_liquidations']} 条记录，{r['n_events']} 次脉冲"))
    if r["n_liquidations"]:
        lines.append(md(f"⚖️ 强平金额：多单 {fmt_usd(r['long_liq_usd'])} · 空单 {fmt_usd(r['short_liq_usd'])}"))
        venues = [f"{label} {fmt_usd(r[key])}" for key, label in (
            ("binance_liq_usd", "Binance"), ("bybit_liq_usd", "Bybit"), ("okx_liq_usd", "OKX"))
            if r.get(key) is not None]
        if venues:
            lines.append(md("🏛 分所强平：" + " · ".join(venues)))
        if r.get("coinm_liq_usd"):
            lines.append(md(f"🏦 其中币本位：{fmt_usd(r['coinm_liq_usd'])}"))
    event = r.get("highlight_event")
    if event:
        lines.append("🏆 金额最大事件：" + _event_history(event, as_of=r["end_ts"]))
        if r["n_events"] > 1:
            lines.append("/events 查看近期事件")
    reference = r.get("reference_price")
    if reference is not None:
        lines.extend(["", md(f"📍 当前参考价：{_fmt_price(reference)}")])
    for key, label in (("long_cluster", "多单"), ("short_cluster", "空单")):
        band = r.get(key) or {}
        if band.get("cluster_low") is None:
            continue
        position = ""
        if reference is not None:
            if reference < band["cluster_low"]:
                position = "现价在带下方"
            elif reference > band["cluster_high"]:
                position = "现价在带上方"
            else:
                position = "现价在带内"
        zone = _fmt_cluster(band, f"{label}金额")
        lines.append(md(f"🧱 {label}强平集中区：{zone}" + (f" · {position}" if position else "")))
    coverage = [f"{venue} {part:.0%}" for venue, part in (r.get("feed_coverage") or {}).items()]
    if coverage:
        lines.append(md("📡 强平通道连接覆盖：" + " · ".join(coverage)))
    if r["regime"] != "insufficient":
        lines.append("💡 如已有保护仓位，可据此复核对冲安排。")
    if event:
        lines.extend(["", _event_id(event["id"])])
    return "\n".join(lines)


def _compact_age(seconds: float) -> str:
    s = max(0, int(seconds))
    days, s = divmod(s, 86400)
    hours, s = divmod(s, 3600)
    minutes, s = divmod(s, 60)
    if days:
        return f"{days}d{hours}h"
    if hours:
        return f"{hours}h{minutes}m"
    if minutes:
        return f"{minutes}m{s}s" if s else f"{minutes}m"
    return f"{s}s"


def _short_day(date: str) -> str:
    parts = date.split("-")
    if len(parts) == 3 and len(parts[0]) == 4:
        return f"{parts[1]}-{parts[2]}"
    return date


def _status_trigger_lines(det: BtcPulseDetector, now_ts: float) -> list[str]:
    rules = det.cfg["detection"]
    amount = det.effective_min_usd(now_ts)
    mark = "（自定义）" if "min_total_usd" in det.overrides else ""
    window = float(rules["window_seconds"])
    seconds = int(rules["min_active_seconds"])
    quiet = float(rules["quiet_seconds"])
    end = det.end_usd_for()
    mult = float(rules["baseline_multiplier"])
    lines = [f"🎯 触发门槛 {fmt_usd(amount)}{mark}"]
    if seconds:
        lines.append(f"⏱ {window:g} 秒内达到门槛，或至少 {seconds} 秒且达到 {fmt_usd(amount / 2)}")
    else:
        lines.append(f"⏱ {window:g} 秒内达到门槛")
    close = f"低于 {fmt_usd(end)} 满 {quiet:g} 秒收口"
    if mult <= 0:
        lines.append(f"🛑 {close}")
    else:
        healthy, avg_min = det.baseline_evidence(now_ts)
        if not healthy:
            pause = "覆盖不足，密度路径暂不启用；" if seconds else "覆盖不足，仅完整金额门槛有效；"
            lines.append(f"⚠️ {pause}{close}")
        elif avg_min is None:
            lines.append(f"⏳ 基线暖机中，需 {det.min_base_min:g} 分钟；{close}")
        else:
            density = f"、密度 ≥ {mult / 2:g} 倍" if seconds else ""
            lines.append(f"✅ 有基线时完整路径 ≥ {mult:g} 倍{density}；{close}")
    return lines


def msg_status(det: BtcPulseDetector, state: MarketState, now: float | None = None) -> str:
    now_ts = time.time() if now is None else now
    det.window.expire(now_ts)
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

    params = det.get_params()
    ev_str = f"{_bj_time(det.event.triggered_at)} 触发" if det.event else "无"
    oi_parts = []
    if oi_bn is not None:
        oi_parts.append(f"BN {oi_bn/1000:.1f}k")
    if oi_bb is not None:
        oi_parts.append(f"BB {oi_bb/1000:.1f}k")
    if oi_ox is not None:
        oi_parts.append(f"OKX {oi_ox/1000:.1f}k")
    oi_main = "—"
    if oi_tot is not None:
        oi_main = f"{oi_tot:,.0f} BTC"
        if oi_pct is not None:
            oi_main += f" · 7 日分位 {oi_pct:.0f}%"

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
    feed_lines = []
    short_venue = {"Binance": "BN", "Bybit": "BB", "OKX": "OKX"}
    for venue, names in liquidation_feeds(det.cfg).items():
        records = [feeds.get(name, {}) for name in names]
        connected = sum(r.get("connected_since") is not None for r in records)
        last_liq = max((r.get("last_liquidation_at", 0.0) for r in records), default=0.0)
        if last_liq:
            latest = "强平 " + _compact_age(max(0.0, now_ts - last_liq)) + "前"
        else:
            latest = "强平未收到"
        feed_lines.append(f"📡 {short_venue.get(venue, venue)} {connected}/{len(names)} · {latest}")
    saved = det.db.get_settings(prefix="scheduler.")
    states = {"sent": "已发送", "unknown": "结果未知", "sending": "发送中",
              "failed": "失败", "disabled": "未启用"}
    receipts = []
    for slot, icon, title in (("bedtime", "🌙", "睡前"), ("morning", "☀️", "晨报")):
        receipt = saved.get(f"scheduler.delivery.{slot}", "")
        date, _, status = receipt.partition(" ")
        legacy = saved.get(f"scheduler.last_{slot}_date")
        if receipt:
            detail = f"{_short_day(date)} {states.get(status, '状态未知')}"
        elif legacy:
            detail = f"{_short_day(legacy)} 送达未记录"
        else:
            detail = "无回执"
        receipts.append(f"{icon} {title} {detail}")
    notice = det.db.get_settings(prefix="event.delivery.").get("event.delivery.latest", "")
    event_id, kind, status = (notice.rsplit(" ", 2) + ["", "", ""])[:3]
    kind_name = {"open": "开仓", "close": "收口", "retest": "复测"}.get(kind)
    if kind_name and status:
        event_notice = f"{event_id} {kind_name} {states.get(status, '状态未知')}"
    else:
        event_notice = "无回执"
    rejected = {f"{venue} {reason}": count for (venue, reason), count in det.rejected_liqs.items()}
    rejected.update({f"OKX {key}": count for key, count in state.okx_parse_issues.items()})
    diagnosis = " · ".join(f"{key} {count} 条" for key, count in rejected.items())
    diagnosis = diagnosis.replace("stale_event_time", "时间过旧，实时检测排除")
    samples = {}
    for key, title in (("binance_oi", "BN OI"), ("bybit_oi", "BB OI"), ("okx_oi", "OKX OI"),
                       ("coinbase_quote", "Coinbase 报价")):
        at = (feeds.get(key) or {}).get("received_at")
        if at is not None:
            samples[title] = max(0.0, now_ts - at)
    wanted = ("BN OI", "BB OI", "OKX OI", "Coinbase 报价")
    if all(title in samples and int(samples[title]) == 0 for title in wanted):
        sample_lines = ["🔄 OI 与 Coinbase 报价刚更新"]
    else:
        sample_lines = []
        for title in wanted:
            if title not in samples:
                sample_lines.append(f"⏳ {title} 缺样")
            elif int(samples[title]) > 0:
                sample_lines.append(f"⏳ {title} {_compact_age(samples[title])}前")
        if not sample_lines:
            sample_lines = ["🔄 已收到的 REST 样本刚更新"]

    safety_str = "无通道状态"
    if det.collector is not None and hasattr(det.collector, "safety_summary"):
        saf = det.collector.safety_summary(now_ts)
        bn_w = saf.get("binance_weight")
        w_part = f" · 权重 {bn_w}" if bn_w is not None else ""
        trips = int(saf.get("total_trips") or 0)
        if saf.get("blocked"):
            b_items = ", ".join(
                f"{b['name']}({int(b['blocked_remaining_s'])}s)" for b in saf["blocked"]
            )
            safety_str = f"🟠 退避熔断中：{b_items}{w_part}"
        else:
            safety_str = f"🟢 正常（熔断 {trips} 次{w_part}）"

    hidden_overrides = {"min_total_usd", "retest_minutes"}
    custom_lines = [
        f"⚙️ 自定义 · {_param_label(key)} {_display_param(key, params[key], det.tz_offset)}"
        for key in sorted(det.overrides) if key not in hidden_overrides
    ]
    retest_value = fmt_param_value("retest_minutes", params["retest_minutes"])
    if retest_value.startswith("关闭"):
        retest_value = "关闭"
    if "retest_minutes" in det.overrides:
        retest_value += "（自定义）"
    spot_5m = fmt_net_usd(flow_5m["spot_delta_usd"] if flow_5m["spot_bars"] else None)
    perp_5m = fmt_net_usd(flow_5m["perp_delta_usd"] if flow_5m["perp_bars"] else None)
    ls_text = f"{gl:.2f}" if gl is not None else "—"
    top_text = f"{tl:.2f}" if tl is not None else "—"
    basis_text = f"{basis:+.3f}%" if basis is not None else "—"
    perp_text = f"{perp_spot:+.3f}%" if perp_spot is not None else "—"
    clock = local_dt(now_ts, 8).strftime("%H:%M:%S")
    event_icon = "🚨" if det.event else "💤"

    lines = [
        f"📊 *{md('BTCTrace 实时面板')}*",
        f"⏱ {md(clock + ' 北京时间')}",
        "",
        md(f"{event_icon} 进行中事件：{ev_str}"),
        *([_event_id(det.event.id)] if det.event else []),
        *([md("⚠️ 采集诊断 · " + diagnosis)] if diagnosis else []),
        "",
        f"₿ *{md('BTC 行情快照')}*",
        f"💲 {md('价格')} *{md(_fmt_price(p_now))}*",
        md(f"🌡 Coinbase 溢价 {cb_str}"),
        md(f"📊 持仓 {oi_main}"),
        *([md("🏛 " + " · ".join(oi_parts))] if oi_parts else []),
        md(f"💸 资金费率：{fr_str}"),
        md(f"📐 标记−指数：{basis_text}"),
        md(f"💱 永续−现货：{perp_text}"),
        md(f"🌊 5m 主动买卖：现货 {spot_5m} · 合约 {perp_5m}"),
        md(f"⚖️ 账户/大户多空比：{ls_text} / {top_text}"),
        "",
        "⚙️ *检测参数*",
        *[md(line) for line in _status_trigger_lines(det, now_ts)],
        *([md(line) for line in custom_lines]),
        md("🗓 定时：睡前 "
           f"{_shift_clock(det.bedtime_time, 8 - det.tz_offset)} · 晨报 "
           f"{_shift_clock(det.morning_time, 8 - det.tz_offset)}（回看 {det.lookback_hours:g}h）"),
        md(f"🔎 复测 {retest_value}"),
        "",
        f"📡 *{md('运行与护盾')}*",
        md(f"⌛ 运行 {uptime} · 收到强平 {det.msg_count} 条"),
        *([] if det.last_tick and _bj_time(det.last_tick) == _bj_time(now_ts)
          else [md("🕒 最近检测 " + (_bj_time(det.last_tick) if det.last_tick else "等待首轮"))]),
        *[md(line) for line in receipts],
        md("📨 最近通知 " + event_notice),
        md("🖥 资源占用：" + format_process_stats()),
        md("🛡 REST 退避：" + safety_str),
        *[md(line) for line in feed_lines],
        *[md(line) for line in sample_lines],
        md(f"💥 当前视窗 {fmt_usd(w.total)} · {w.active_seconds}s 活跃"),
        "",
        "🧭 /help 查看指令",
    ]
    return "\n".join(lines)


def msg_recent_events(db: Database, tz_offset_hours: float = 8.0, limit: int = 5) -> str:
    rows = db.list_events(limit)
    if not rows:
        return f"📭 {md('暂未记录到 BTC 强平脉冲事件。')}"
    lines = [md(f"最近 {len(rows)} 次 BTC 强平事件 · 北京时间（UTC+8）")]
    for row in rows:
        lines.extend(["", _event_history(row), _event_id(row["id"])])
    return "\n".join(lines)


def msg_readme() -> str:
    return "\n".join([
        "*BTCTrace v2 功能简介*",
        "强平来源 · Binance、Bybit、OKX。Coinbase 提供现货溢价参照。",
        "", "*怎样读一次事件*",
        "触发看强平规模与方向；收口看新增金额与出清评估。",
        "复测只检验 Binance BTCUSDT 同侧强平带。多单看回踩，空单看反抽。",
        "历史强平集中区记录过去发生强平的位置；本事件密集带只统计本轮。",
        "", "*怎样读评分*",
        "隔夜波动风险分越高，市场脆弱性信号越多。「挂树风险」是这类风险的俗称。",
        "接针衰竭评分越高，本轮强平减弱的证据越强。前兆描述触发前的活跃度。",
        "OI 是未平仓合约持仓量。可比持仓变化只比较两端均有样本的合约。",
        "Coinbase 溢价比较 Coinbase 与 Binance 的 BTC 现货价格。",
        "", "/status 查看当前作息、触发路径与 REST 安全护盾状态",
        "/events 查看历史事件与复测结果",
        md("运维回放可在运行目录执行 python btctrace.py --replay 原始ID。"),
    ])


def _param_label(key: str) -> str:
    labels = {"bedtime_report_time": "体检时间", "morning_report_time": "晨报时间"}
    return labels.get(key) or resolve_param_key(key).label


def _shift_schedule(value: str, hours: float) -> str:
    """Translate a normalized command clock between Beijing and scheduler time."""
    if value == "off":
        return value
    return "-".join(_shift_clock(clock, hours) for clock in value.split("-"))


def _display_param(key: str, value, offset: float) -> str:
    if key in ("bedtime_report_time", "morning_report_time"):
        if value == "off":
            return "关闭"
        return _shift_schedule(value, 8 - offset) + "（UTC+8）"
    return fmt_param_value(key, value)


def msg_help() -> str:
    lines = [
        f"🧭 *{md('BTCTrace 指令说明')}*",
        "",
        f"• `/readme` — {md('查看 BTCTrace 核心功能与评分规则简介')}",
        f"• `/check` — {md('查看当前 BTC 波动风险')}",
        f"• `/night [小时]` — {md('回看 0.5～48 小时；省略时长沿用当前晨报设置')}",
        f"• `/status` — {md('查看 BTC 实时微观指标、日夜模式与阈值')}",
        f"• `/events` — {md('查看最近 1～15 次事件及结果，默认 5 次')}",
        f"• `/set <参数> <数值>` — {md('保存自定义参数')}",
        f"• `/reset [参数]` — {md('恢复指定项；省略参数恢复全部自定义项')}",
        f"• `/restart` — {md('清除启动限额并重新启动；暂停交易所连接时用它恢复')}",
        "",
        f"⚙️ *{md('常用可调参数 (括号为简写)')}*",
    ]
    previous = None
    for s in PARAM_SPECS:
        if s.section != previous:
            lines.append({"detection": "检测", "scoring": "复测", "schedule": md("作息（北京时间 UTC+8）")}[s.section])
            previous = s.section
        aliases = ", ".join(s.aliases[:2])
        lines.append(
            f"• `{_md_code(s.key)}` \\(`{_md_code(aliases)}`\\): {md(_param_label(s.key))} · {md('例')} `{_md_code(s.example)}`"
        )
    lines.extend([
        "",
        f"💡 *{md('常用调参示例')}*",
        "• `/set usd 350k`",
        "• `/set bedtime 01:00 morning 07:00`",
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

    if cmd == "/restart":
        return msg_restart_ack()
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
            tok = re.sub(r"(?:h|小时)$", "", args_str.lower())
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
                n = int(args_str)
                if not 1 <= n <= 15:
                    raise ValueError
            except ValueError:
                return md("条数须为 1～15 的整数，例如 /events 5。")
        return msg_recent_events(det.db, tz_offset_hours=det.tz_offset, limit=n)

    if cmd == "/threshold":
        if not args_str:
            return msg_status(det, det.state, now=now)
        cmd = "/set"

    if cmd == "/set":
        if not args_str:
            return "\n".join([
                f"ℹ️ *{md('用法')}:* `/set <参数> <数值> ...`",
                f"{md('示例')}: `/set usd 400k`",
                f"{md('当前规则')}: {md(msg_rule_summary(det.cfg['detection'], det.cfg['schedule']))}",
                md("发送 /help 查看所有参数名与格式。"),
            ])
        try:
            updates, retired = parse_set_args(args_str)
            for key, value in updates.items():
                if resolve_param_key(key).kind in ("hhmm", "hhmm_range"):
                    updates[key] = _shift_schedule(value, det.tz_offset - 8)
            if retired:
                det.drop_retired_params()
            changes = det.apply_params(updates, persist=True, now=now) if updates else {}
        except ValueError as e:
            return md(f"参数错误 · {str(e)[:180]}")
        except sqlite3.Error:
            log.exception("failed to persist Telegram parameters")
            return md("保存状态未确认，请用 /status 核对当前运行值。")
        if retired and not changes:
            return "夜间降噪和夜间静音已取消，相关保存值已删除。"
        lines = ["✅ *自定义参数已更新并保存*"]
        for key, (old, new) in changes.items():
            change = _display_param(key, new, det.tz_offset)
            if old == new:
                change += "（数值未变，已保存为自定义值）"
            else:
                change = f"{_display_param(key, old, det.tz_offset)} → {change}"
            lines.append(md(f"• {_param_label(key)} · {change}"))
        if "retest_minutes" in changes:
            lines.append("新时长适用于后续启动的复测。")
        if {"bedtime_report_time", "morning_report_time"} & changes.keys():
            lines.append("对应报告按新时间重新判断当日排程。")
        if retired:
            lines.append("夜间降噪和夜间静音已取消，相关保存值已删除。")
        return "\n".join(lines)

    if cmd == "/reset":
        all_params = not args_str or args_str.lower() == "all"
        before = set(det.overrides)
        try:
            retired = [] if all_params else [tok for tok in args_str.split() if retired_param_name(tok)]
            if retired:
                det.drop_retired_params()
            if not all_params and retired and len(retired) == len(args_str.split()):
                return "夜间降噪和夜间静音已取消，相关保存值已删除。"
            keys = None if all_params else [
                resolve_param_key(tok).key for tok in args_str.split() if not retired_param_name(tok)
            ]
            changes = det.reset_params(keys=keys, persist=True, now=now)
        except ValueError as e:
            return md(f"参数错误 · {str(e)[:180]}")
        except sqlite3.Error:
            log.exception("failed to reset Telegram parameters")
            return md("恢复状态未确认，请用 /status 核对当前运行值。")
        lines = []
        for key, (old, new) in changes.items():
            value = _display_param(key, new, det.tz_offset)
            if old != new:
                lines.append(md(f"• {_param_label(key)} · {_display_param(key, old, det.tz_offset)} → {value}"))
            elif key in before:
                lines.append(md(f"• {_param_label(key)} · 已取消覆盖，仍为 {value}"))
        if retired:
            lines.append("夜间降噪和夜间静音已取消，相关保存值已删除。")
        if not lines:
            return "所选参数均已采用配置文件值，无需恢复。"
        if "retest_minutes" in before and "retest_minutes" in changes:
            lines.append("恢复后的时长适用于后续启动的复测。")
        title = "已恢复全部自定义项" if all_params else "已恢复指定项"
        return "\n".join([title, *lines])

    if not str(chat_id).startswith("-") or target:
        return md("❓ 未知指令，发送 /help 查看可用指令。")
    return None
