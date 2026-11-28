# ⚡ BTCTrace

**BTC 合约专属多所共振强平脉冲、接针衰竭度与过夜风控雷达**（独立运行，不影响原 `fusetrace`）。

专为 **「白天左侧接针 (A) + 少数右侧顺势 (B) + 凌晨防挂树 & 早起拆对冲 (C)」** 场景打造，100% 剔除山寨币杂音，整合 **Binance + Bybit + OKX + Coinbase** 全网公开数据（主价格基准以 Binance `BTCUSDT` 为准）。

---

## 核心功能

1. **四所全网纯净实时采集（免 API Key + IP 防封安全网）**
   - **强平流**：`Binance` (`BTCUSDT`/`BTCUSDC` + 币本位 `BTCUSD_PERP`) + `Bybit` (`BTCUSDT`/`BTCUSD`) + `OKX` (`BTC-USDT-SWAP`/`BTC-USD-SWAP`/`BTC-USDC-SWAP`)，默认触发门槛 `$1.5M`（夜间 `3x`）。
   - **微观与美盘溢价**：全网三所汇总 OI（7 天历史分位 + 同口径 ΔOI）、Coinbase 现货溢价指数 (`CB Premium %`)、三所资金费率、Binance 1m 现货/合约主动买卖差 (CVD) 与 5m 散户/大户多空比。
   - **IP 防封安全网**：单实例互斥锁、域名级 RPM 限速桶 + 请求抖动、Binance 权重表头 (`1400/1800`) 主动降速、HTTP `429/418/403` 与 OKX `50011` / Bybit `10006` 递增退避熔断（`300s → 900s → 1800s` + Telegram 三级告警）、WS 断线风暴防护。
2. **盘中左侧接针滤波器（0~100 接针衰竭评分）**
   - 🟢 **左侧关注 · 杠杆出清针 (≥65 分)**：全网同口径 OI 实质净下降 + 合约贴水/现货承接/CB 正溢价 + 币本位共振，标出**强平密集价格带**与**跨所共振标签**（`🌐 三所共振` / `🔀 双所联动` / `🎯 单所定点插针`）。
   - 🔴 **左侧禁区 · 增仓顺势浪**：爆仓同时 OI 逆势增加、现货领跌或 Coinbase 深度负溢价，提醒管住手别接飞刀（偏右侧顺势 B）。
3. **贴合 UTC+8 作息的过夜风控闭环**
   - **01:00 自动推送 / `/check`**：**睡前「挂树风险」体检**（三所 7d OI 分位 + 4h 现货/合约背离 + CB 溢价趋势 + 散户/大户劈叉 + 费率基差），高危局直接提示空仓睡觉。
   - **01:30–07:00 自动夜间降噪**：报警门槛自动乘以 `night_multiplier`（默认 `3x`），小波动静默记录不打扰休息。
   - **07:00 自动推送 / `/night [小时]`**：**晨间「夜间复盘与拆对冲指南」**，定性昨晚属于「现货驱动真趋势」还是「合约洗盘出清」，汇总分所强平分布并给出多/空强平密集区作为白天拆对冲参考位。

---

## 快速上手

### 1. 创建 Telegram Bot 环境变量

```bash
cat << 'EOF' > ~/.btctrace.env
export BTCTRACE_TG_TOKEN="你的Bot_Token"
export BTCTRACE_TG_CHAT_ID="你的Chat_ID"
# 如需通过本地代理访问交易所 / Telegram，请取消注释并修改端口：
# export http_proxy="http://127.0.0.1:<port>"
# export https_proxy="http://127.0.0.1:<port>"
EOF
chmod 600 ~/.btctrace.env
```

### 2. 部署到远程设备（Termux / Linux）

将代码同步到远程设备的 `~/btctrace/` 目录，然后通过 `start.sh` 启动即可：

```bash
# 在远程设备上
cd ~/btctrace
chmod +x *.sh
bash start.sh
```

`start.sh` 会在 `tmux` 守护会话中自动运行，支持进程退出后 5 秒自动重启。

---

## Telegram 交互指令

| 指令 | 说明 |
|---|---|
| `/check` | 立即做一次 BTC「挂树风险」体检（0~100 分） |
| `/night [小时]` | 查看近 N 小时复盘与拆对冲指南（默认 `6h`，例 `/night 8`） |
| `/status` | 查看三所总 OI、CB 溢价、各所费率、5m 主动流、安全护盾与日/夜阈值 |
| `/events` | 查看最近 5 次 BTC 强平脉冲与密集价格带 |
| `/set <参数> <值>` | 实时调参并持久化，例 `/set usd 1.5m night_mult 3x bedtime 01:00 sleep 01:30-07:00` |
| `/reset [参数]` | 恢复 `config.yaml` 默认值 |
| `/readme` | 介绍 BTCTrace 的核心功能、评分维度与安全护盾 |
| `/help` | 查看全部指令与参数别名 |

---

## 常用本地 CLI 命令

```bash
# 1. 探测全部 4 家交易所 BTC WS 与公开 REST 端点
python btctrace.py --probe

# 2. 离线跑一次完整模拟事件
python btctrace.py --simulate
python btctrace.py --db btctrace_sim.db --replay latest

# 3. 命令行直接查看一次睡前体检 / 6小时复盘
python btctrace.py --check
python btctrace.py --night 6

# 4. 查看历史事件并离线重播
python btctrace.py --list-events
python btctrace.py --replay latest
```
