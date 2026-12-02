"""btctrace - 配置加载、本地时间窗口与动态参数解析。"""
from __future__ import annotations

import math
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEFAULTS: dict = {
    "source": {
        "fstream_ws_url": (
            "wss://fstream.binance.com/market/stream"
            "?streams=btcusdt@forceOrder/btcusdc@forceOrder/btcusdt@kline_1m/btcusdc@kline_1m"
        ),
        "dstream_ws_url": (
            "wss://dstream.binance.com/market/stream"
            "?streams=btcusd_perp@forceOrder/btcusd_perp@kline_1m"
        ),
        "spot_ws_url": "wss://stream.binance.com:443/ws/btcusdt@kline_1m",
        "trade_flow_enabled": True,
        "spot_trade_ws_url": "wss://stream.binance.com:443/ws/btcusdt@aggTrade",
        "perp_trade_ws_url": "wss://fstream.binance.com/market/ws/btcusdt@aggTrade",
        "fapi_rest_url": "https://fapi.binance.com",
        "dapi_rest_url": "https://dapi.binance.com",
        "spot_rest_url": "https://api.binance.com",
        "bybit_enabled": True,
        "bybit_linear_ws_url": "wss://stream.bybit.com/v5/public/linear",
        "bybit_inverse_ws_url": "wss://stream.bybit.com/v5/public/inverse",
        "bybit_rest_url": "https://api.bybit.com",
        "okx_enabled": True,
        "okx_ws_url": "wss://ws.okx.com:443/ws/v5/public",
        "okx_rest_url": "https://www.okx.com",
        "coinbase_enabled": True,
        "coinbase_rest_url": "https://api.exchange.coinbase.com",
        "poll_interval_seconds": 60,
        "ls_poll_interval_seconds": 300,
        "request_timeout": 6.0,
        "backoff_seconds": 300.0,
    },
    "safety": {
        "binance_fapi_max_rpm": 24,
        "binance_dapi_max_rpm": 18,
        "binance_spot_max_rpm": 12,
        "bybit_max_rpm": 20,
        "okx_max_rpm": 20,
        "coinbase_max_rpm": 12,
        "binance_weight_soft_limit": 1400,
        "binance_weight_hard_limit": 1800,
        "min_request_gap_seconds": 0.25,
        "ws_max_reconnects_10m": 8,
        "ws_storm_cooldown_seconds": 120,
        "enable_singleton_lock": True,
    },
    "detection": {
        "window_seconds": 60,
        "min_total_usd": 1_500_000,
        "night_multiplier": 3.0,
        "min_active_seconds": 8,
        "baseline_minutes": 60,
        "min_baseline_minutes": 10,
        "baseline_multiplier": 4.0,
        "end_ratio": 0.4,
        "quiet_seconds": 25,
        "cluster_bin_usd": 50.0,
        "max_timeline_rows": 5000,
    },
    "schedule": {
        "tz_offset_hours": 8.0,
        "bedtime_report_time": "01:00",
        "morning_report_time": "07:00",
        "sleep_window": "01:30-07:00",
        "night_mute_alerts": False,
        "overnight_lookback_hours": 6.0,
    },
    "scoring": {
        "oi_flush_full_pct": 0.8,
        "oi_build_warn_pct": 0.15,
        "basis_overshoot_pct": 0.06,
        "coinm_full_share": 0.15,
        "retail_crowded_long": 2.3,
        "retail_crowded_short": 0.65,
        "cb_premium_bull_pct": 0.03,
        "cb_premium_bear_pct": -0.05,
        # 参考磁力带：历史 N 小时多空强平分侧聚类（上方空 / 下方多）
        "magnet_lookback_hours": 6.0,
        "magnet_min_side_usd": 200_000.0,
        # 触发前兆：脉冲前暖机评分（0~1）
        "precursor_lookback_minutes": 10.0,
        "precursor_liq_ref_usd": 500_000.0,
        "retest_minutes": 10,
    },
    "storage": {
        "path": "btctrace.db",
        "retention_days": 0,
        "store_all_liquidations": True,
    },
    "telegram": {
        "enabled": False,
        "bot_token": "YOUR_BOT_TOKEN",
        "chat_id": "YOUR_CHAT_ID",
        "notify_on_start": True,
        "notify_on_open": True,
        "notify_on_close": True,
        "start_cooldown_seconds": 180,
        "timeout_seconds": 20,
        "commands_enabled": True,
        "poll_timeout_seconds": 25,
        "allowed_user_ids": "",
    },
    "logging": {"level": "INFO"},
}


def _strip_comment(line: str) -> str:
    quote = None
    for i, ch in enumerate(line):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
        elif ch == "#" and (i == 0 or line[i - 1].isspace()):
            return line[:i]
    return line


def _scalar(v: str):
    v = v.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        return v[1:-1]
    low = v.lower()
    if low in ("true", "yes", "on"):
        return True
    if low in ("false", "no", "off"):
        return False
    for cast in (int, float):
        try:
            return cast(v)
        except ValueError:
            pass
    return v


def _mini_yaml(text: str) -> dict:
    """两层 YAML 极简解析器（未安装 PyYAML 时兜底）。"""
    root: dict = {}
    section = root
    for raw in text.splitlines():
        line = _strip_comment(raw).rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip())
        key, _, val = line.strip().partition(":")
        key = key.strip()
        if indent == 0:
            if val.strip() == "":
                section = root.setdefault(key, {})
            else:
                root[key] = _scalar(val)
                section = root
        else:
            section[key] = _scalar(val)
    return root


def load_config(path: str) -> dict:
    cfg = {k: dict(v) for k, v in DEFAULTS.items()}
    p = Path(path)
    if not p.exists():
        print(f"[warn] {path} not found, using built-in defaults", file=sys.stderr)
        return cfg
    text = p.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore

        user = yaml.safe_load(text) or {}
    except ImportError:
        user = _mini_yaml(text)
    for section, values in user.items():
        if isinstance(values, dict):
            cfg.setdefault(section, {}).update(values)
    # 兼容 _mini_yaml / PyYAML 把 "off" 解析成 False 的情况
    sched = cfg["schedule"]
    for k in ("bedtime_report_time", "morning_report_time", "sleep_window"):
        if sched.get(k) is False or sched.get(k) is None:
            sched[k] = "off"
        else:
            sched[k] = str(sched[k])
    return cfg


# --------------------------------------------------------------------------
# BTC 合约识别与时间窗口工具
# --------------------------------------------------------------------------
def is_btc_symbol(sym: str) -> bool:
    return re.fullmatch(r"BTC(?:USDT|USDC|USD)(?:_(?:PERP|[0-9]{6}))?", sym.upper()) is not None


def is_coin_m(sym: str) -> bool:
    """识别 BTC 币本位反向合约（如 BTCUSD_PERP、BTCUSD_261225）。"""
    up = sym.upper()
    return "_" in up and up.split("_", 1)[0] == "BTCUSD"


def market_of(sym: str) -> str:
    up = sym.upper()
    if is_coin_m(up):
        return "COINM"
    if up.startswith("BTCUSDC"):
        return "USDC"
    return "USDT"


def local_dt(ts: float, tz_offset_hours: float = 8.0) -> datetime:
    tz = timezone(timedelta(hours=float(tz_offset_hours)))
    return datetime.fromtimestamp(ts, tz=tz)


_HHMM_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def parse_hhmm(val: str | bool | None) -> tuple[int, int] | None:
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip().lower()
    if s in ("", "off", "none", "关闭", "false", "0"):
        return None
    m = _HHMM_RE.match(s)
    if not m:
        raise ValueError(f"时间格式无效 '{val}'，应为 HH:MM（如 01:00）或 off")
    h, mn = int(m.group(1)), int(m.group(2))
    if not (0 <= h <= 23 and 0 <= mn <= 59):
        raise ValueError(f"时间超出范围 '{val}'，小时需 00~23、分钟需 00~59")
    return h, mn


def normalize_hhmm(val: str | bool | None) -> str:
    parsed = parse_hhmm(val)
    if parsed is None:
        return "off"
    return f"{parsed[0]:02d}:{parsed[1]:02d}"


def parse_time_window(window_str: str | bool | None) -> tuple[tuple[int, int], tuple[int, int]] | None:
    if window_str is None or isinstance(window_str, bool):
        return None
    s = str(window_str).strip().lower()
    if s in ("", "off", "none", "关闭", "false"):
        return None
    s = s.replace("~", "-").replace("～", "-").replace("—", "-").replace("至", "-")
    parts = [p.strip() for p in s.split("-")]
    if len(parts) != 2:
        raise ValueError(f"时间段格式无效 '{window_str}'，应为 HH:MM-HH:MM（如 01:30-07:00）或 off")
    start = parse_hhmm(parts[0])
    end = parse_hhmm(parts[1])
    if start is None or end is None:
        raise ValueError(f"时间段不可部分为 off：'{window_str}'")
    if start == end:
        raise ValueError(f"时间段起止不能相同：'{window_str}'")
    return start, end


def normalize_time_window(window_str: str | bool | None) -> str:
    parsed = parse_time_window(window_str)
    if parsed is None:
        return "off"
    (sh, sm), (eh, em) = parsed
    return f"{sh:02d}:{sm:02d}-{eh:02d}:{em:02d}"


def is_in_time_window(ts: float, window_str: str | bool | None, tz_offset_hours: float = 8.0) -> bool:
    try:
        parsed = parse_time_window(window_str)
    except ValueError:
        return False
    if parsed is None:
        return False
    (sh, sm), (eh, em) = parsed
    dt = local_dt(ts, tz_offset_hours)
    cur_m = dt.hour * 60 + dt.minute
    s_m = sh * 60 + sm
    e_m = eh * 60 + em
    if s_m < e_m:
        return s_m <= cur_m < e_m
    return cur_m >= s_m or cur_m < e_m


# --------------------------------------------------------------------------
# 动态可调参数规格（用于 Telegram /set /reset 与 SQLite settings 持久化）
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class ParamSpec:
    key: str
    section: str
    aliases: tuple[str, ...]
    kind: str
    min_val: float
    max_val: float
    min_exclusive: bool
    label: str
    example: str


PARAM_SPECS: tuple[ParamSpec, ...] = (
    ParamSpec("min_total_usd", "detection", ("usd", "total", "min_usd", "amount"),
              "usd", 1.0, 1e12, False, "日间视窗爆仓金额阈值", "500k / 1.2m / 50w"),
    ParamSpec("night_multiplier", "detection", ("night_mult", "night_x", "sleep_mult"),
              "multiplier", 1.0, 50.0, False, "夜间睡眠时段阈值倍率", "3x / 2.5"),
    ParamSpec("min_active_seconds", "detection", ("density", "active_s", "pulse"),
              "int", 0, 600, False, "脉冲密度触发秒数(0=关闭)", "8 / 0"),
    ParamSpec("window_seconds", "detection", ("window", "win", "window_s"),
              "seconds", 5.0, 3600.0, False, "滑动视窗时长(秒)", "60 / 90s"),
    ParamSpec("baseline_multiplier", "detection", ("mult", "multiplier", "base_mult", "x"),
              "multiplier", 0.0, 1000.0, False, "基线倍率(0=关闭)", "4 / 3.5x / 0"),
    ParamSpec("baseline_minutes", "detection", ("baseline", "base_min", "base"),
              "minutes", 1, 1440, False, "基线回看时长(分钟)", "60 / 60m"),
    ParamSpec("min_baseline_minutes", "detection", ("warmup", "min_base", "warm"),
              "minutes", 0, 1440, False, "基线暖机时长(分钟)", "10 / 10m"),
    ParamSpec("end_ratio", "detection", ("end", "ratio"),
              "ratio", 0.0, 1.0, True, "平息比例(相对阈值)", "0.4 / 40%"),
    ParamSpec("quiet_seconds", "detection", ("quiet", "quiet_s"),
              "seconds", 1.0, 3600.0, False, "平息结束时长(秒)", "25 / 30s"),
    ParamSpec("retest_minutes", "scoring", ("retest",),
              "minutes", 0, 60, False, "收口复测时长(分钟，0=关闭)", "10 / 15 / 0"),
    ParamSpec("bedtime_report_time", "schedule", ("bedtime", "check_time"),
              "hhmm", 0.0, 0.0, False, "睡前挂树体检时间(UTC+8)", "01:00 / off"),
    ParamSpec("morning_report_time", "schedule", ("morning", "night_time"),
              "hhmm", 0.0, 0.0, False, "晨间拆锁简报时间(UTC+8)", "07:00 / off"),
    ParamSpec("sleep_window", "schedule", ("sleep", "night_window"),
              "hhmm_range", 0.0, 0.0, False, "夜间睡眠降噪时段(UTC+8)", "01:30-07:00 / off"),
    ParamSpec("overnight_lookback_hours", "schedule", ("lookback", "night_hours"),
              "hours", 1.0, 24.0, False, "晨报回看小时数", "6 / 8h"),
    ParamSpec("night_mute_alerts", "schedule", ("night_mute", "mute_night"),
              "bool", 0.0, 0.0, False, "睡眠时段完全静音推送", "false / true"),
)

PARAM_SPEC_MAP: dict[str, ParamSpec] = {s.key: s for s in PARAM_SPECS}
PARAM_ALIAS_MAP: dict[str, ParamSpec] = {}
for _spec in PARAM_SPECS:
    PARAM_ALIAS_MAP[_spec.key.lower()] = _spec
    for _alias in _spec.aliases:
        PARAM_ALIAS_MAP[_alias.lower()] = _spec


def resolve_param_key(name: str) -> ParamSpec:
    spec = PARAM_ALIAS_MAP.get(name.strip().lower())
    if spec is None:
        raise ValueError(f"未知参数 '{name}'，发送 /help 查看支持的参数名")
    return spec


def _parse_float(s: str, spec: ParamSpec) -> float:
    try:
        v = float(s)
    except ValueError:
        raise ValueError(f"'{spec.key}' 数值无效: '{s}'，例: {spec.example}") from None
    if not math.isfinite(v):
        raise ValueError(f"'{spec.key}' 数值无效: '{s}'，例: {spec.example}")
    return v


def _parse_int(s: str, spec: ParamSpec) -> int:
    try:
        return int(s)
    except ValueError:
        raise ValueError(f"'{spec.key}' 须为整数: '{s}'，例: {spec.example}") from None


def parse_param_value(spec: ParamSpec, raw) -> int | float | str | bool:
    if spec.kind == "bool":
        if isinstance(raw, bool):
            return raw
        low = str(raw).strip().lower()
        if low in ("true", "yes", "on", "1", "开", "是"):
            return True
        if low in ("false", "no", "off", "0", "关", "否"):
            return False
        raise ValueError(f"'{spec.key}' 须为布尔值(true/false)，例: {spec.example}")

    if spec.kind == "hhmm":
        if raw is False:
            return "off"
        if isinstance(raw, bool):
            raise ValueError(f"'{spec.key}' 格式无效，例: {spec.example}")
        return normalize_hhmm(str(raw))

    if spec.kind == "hhmm_range":
        if raw is False:
            return "off"
        if isinstance(raw, bool):
            raise ValueError(f"'{spec.key}' 格式无效，例: {spec.example}")
        return normalize_time_window(str(raw))

    if isinstance(raw, bool):
        raise ValueError(f"'{spec.key}' 不接受布尔值，例: {spec.example}")

    val: int | float
    if isinstance(raw, (int, float)):
        if not math.isfinite(raw):
            raise ValueError(f"'{spec.key}' 数值无效，例: {spec.example}")
        if spec.kind in ("int", "minutes"):
            if not float(raw).is_integer():
                raise ValueError(f"'{spec.key}' 须为整数，例: {spec.example}")
            val = int(raw)
        else:
            val = float(raw)
    elif isinstance(raw, str):
        s = raw.strip().replace("_", "").replace(",", "")
        if not s:
            raise ValueError(f"'{spec.key}' 数值不能为空，例: {spec.example}")
        low = s.lower()

        if spec.kind == "usd":
            if s.startswith("$"):
                s = s[1:].strip()
                low = s.lower()
            mult = 1.0
            for suf, factor in (("亿", 1e8), ("b", 1e9), ("m", 1e6), ("w", 1e4), ("万", 1e4), ("k", 1e3)):
                if low.endswith(suf):
                    s = s[: -len(suf)].strip()
                    mult = factor
                    break
            val = _parse_float(s, spec) * mult
        elif spec.kind == "seconds":
            mult = 1.0
            for suf, factor in (("sec", 1.0), ("秒", 1.0), ("s", 1.0), ("min", 60.0), ("分", 60.0), ("m", 60.0)):
                if low.endswith(suf):
                    s = s[: -len(suf)].strip()
                    mult = factor
                    break
            val = _parse_float(s, spec) * mult
        elif spec.kind == "hours":
            for suf in ("hours", "hour", "hrs", "hr", "小时", "h"):
                if low.endswith(suf):
                    s = s[: -len(suf)].strip()
                    break
            val = _parse_float(s, spec)
        elif spec.kind == "minutes":
            for suf in ("分钟", "min", "分", "m"):
                if low.endswith(suf):
                    s = s[: -len(suf)].strip()
                    break
            val = _parse_int(s, spec)
        elif spec.kind == "int":
            val = _parse_int(s, spec)
        elif spec.kind == "multiplier":
            if s.endswith("倍"):
                s = s[:-1].strip()
            elif low.endswith("x"):
                s = s[:-1].strip()
            elif low.startswith("x"):
                s = s[1:].strip()
            val = _parse_float(s, spec)
        elif spec.kind == "ratio":
            if s.endswith("%"):
                val = _parse_float(s[:-1].strip(), spec) / 100.0
            else:
                val = _parse_float(s, spec)
        else:
            raise ValueError(f"不支持的参数类型: {spec.kind}")
    else:
        raise ValueError(f"'{spec.key}' 数值类型无效，例: {spec.example}")

    if not math.isfinite(val):
        raise ValueError(f"'{spec.key}' 数值无效，例: {spec.example}")

    ok = (spec.min_val < val <= spec.max_val) if spec.min_exclusive else (spec.min_val <= val <= spec.max_val)
    if not ok:
        bracket = "(" if spec.min_exclusive else "["
        raise ValueError(
            f"'{spec.key}' 须在 {bracket}{spec.min_val:g}, {spec.max_val:g}] 范围内，例: {spec.example}"
        )
    return int(val) if spec.kind in ("int", "minutes") else float(val)


def parse_set_args(args_str: str) -> dict[str, int | float | str | bool]:
    normalized = args_str.replace("＝", "=").strip()
    tokens = normalized.split()
    if not tokens:
        raise ValueError("缺少参数，格式: /set <参数> <数值>")

    updates: dict[str, int | float | str | bool] = {}
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok == "=":
            raise ValueError("参数格式错误：'=' 前缺少参数名")
        if "=" in tok:
            k_part, _, v_part = tok.partition("=")
            if not k_part:
                raise ValueError("参数格式错误：'=' 前缺少参数名")
            if v_part:
                raw_val = v_part
                i += 1
            else:
                if i + 1 >= len(tokens):
                    raise ValueError(f"参数 '{k_part}' 缺少数值")
                raw_val = tokens[i + 1]
                i += 2
        else:
            k_part = tok
            if i + 1 < len(tokens) and tokens[i + 1] == "=":
                if i + 2 >= len(tokens):
                    raise ValueError(f"参数 '{k_part}' 缺少数值")
                raw_val = tokens[i + 2]
                i += 3
            elif i + 1 < len(tokens) and tokens[i + 1].startswith("="):
                raw_val = tokens[i + 1][1:]
                if not raw_val:
                    raise ValueError(f"参数 '{k_part}' 缺少数值")
                i += 2
            elif i + 1 < len(tokens):
                raw_val = tokens[i + 1]
                i += 2
            else:
                resolve_param_key(k_part)
                raise ValueError(f"参数 '{k_part}' 缺少数值")

        spec = resolve_param_key(k_part)
        updates[spec.key] = parse_param_value(spec, raw_val)

    return updates


def fmt_usd(v: float) -> str:
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1e9:
        return f"{sign}${av / 1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}${av / 1e6:.2f}M"
    if av >= 1e3:
        return f"{sign}${av / 1e3:.1f}K"
    return f"{sign}${av:.0f}"


def fmt_net_usd(value: float | None) -> str:
    if value is None:
        return "缺样"
    if value == 0:
        return "净额 $0"
    return ("净买 " if value > 0 else "净卖 ") + fmt_usd(abs(value))


def fmt_param_value(key: str, val) -> str:
    if key == "min_total_usd":
        return fmt_usd(float(val))
    if key in ("window_seconds", "quiet_seconds"):
        v = float(val)
        return f"{int(v)}s" if v.is_integer() else f"{v:g}s"
    if key in ("baseline_minutes", "min_baseline_minutes"):
        return f"{int(val)}m"
    if key == "retest_minutes":
        return f"{int(val)}m" if val else "关闭 (0)"
    if key == "min_active_seconds":
        v = int(val)
        return "关闭 (0)" if v <= 0 else f"{v}s"
    if key == "night_multiplier":
        return f"x{float(val):g}"
    if key == "baseline_multiplier":
        v = float(val)
        return "关闭 (0)" if v <= 0 else f"x{v:g}"
    if key == "end_ratio":
        v = float(val)
        return f"{v:g} ({v * 100:g}%)"
    if key == "overnight_lookback_hours":
        v = float(val)
        return f"{int(v)}h" if v.is_integer() else f"{v:g}h"
    if key == "night_mute_alerts":
        return "开启" if val else "关闭"
    return str(val)
