# ⚡ BTCTrace

**BTC 合约专属多所共振强平脉冲、接针衰竭度与过夜风控雷达**（独立运行，不影响原 `fusetrace`）。

专为 **「白天左侧接针 (A) + 少数右侧顺势 (B) + 凌晨防挂树 & 早起拆对冲 (C)」** 场景打造，100% 剔除山寨币杂音，整合 **Binance + Bybit + OKX + Coinbase** 全网公开数据（主价格基准以 Binance `BTCUSDT` 为准）。

---

## 核心功能

1. **四所全网纯净实时采集（免 API Key + IP 防封安全网）**
   - **强平流**：`Binance` (`BTCUSDT`/`BTCUSDC` + 币本位 `BTCUSD_PERP`) + `Bybit` (`BTCUSDT`/`BTCUSD`) + `OKX` (`BTC-USDT-SWAP`/`BTC-USD-SWAP`/`BTC-USDC-SWAP`)，默认触发门槛 `$1.5M`，全天相同。实时窗口按强平事件时间计算。超过窗口长度的迟到记录、缺少事件时间的记录和时间戳领先接收时间超过 5 秒的记录只保存在原始强平表（开启 `store_all_liquidations` 时）。
   - **微观与美盘溢价**：全网三所汇总 OI（7 天历史分位 + 同口径 ΔOI）、Coinbase 现货溢价指数 (`CB Premium %`)、三所资金费率、Binance 1m 现货/合约主动买卖差 (CVD) 与 5m 散户/大户多空比。
   - **IP 防封安全网**：单实例互斥锁、域名级 RPM 限速桶 + 请求抖动、Binance 权重表头 (`1400/1800`) 主动降速、HTTP `429/418/403` 与 OKX `50011` / Bybit `10006` 递增退避熔断（`300s → 900s → 1800s` + Telegram 三级告警）、WS 断线风暴防护。
2. **盘中左侧接针滤波器（0~100 接针衰竭评分）**
   - 🟢 **左侧关注 · 杠杆出清针**：总分至少 65，且可比 OI 下降达到 0.15%，同时 Binance 现货和 Coinbase 溢价都没有与强平同向。ΔOI 缺少同合约起止样本时显示不可比。
   - 🔴 **左侧禁区**：同口径 OI 增加达到增仓阈值，或 Binance 现货净成交、Coinbase 溢价与强平同向。后两条不因分数升高而取消。
   - **前兆与收口复测**：前兆截断在第一笔强平前，触发和收口分析各自保存。收口后默认观察 10 根完整的 Binance BTCUSDT 永续 1m K 线。价格先收在密集带外至少 5 基点，再回踩或反抽密集带，可产生「回踩守住」结果。观察中穿过 Binance 同侧密集带远边视为失守。同侧成交少于 2 笔时不启动复测。缺样在窗口结束后再补 15 分钟，仍缺则记为无法判定；到时无复测单独记录。可在 `scoring.retest_minutes` 调整窗口，设为 `0` 关闭。
   - **事件回放**：使用 `--replay` 查看样本时间、合约份额和已记录的复测结果。附带收口后 5/15/30 分钟的极值与最大逆向波动统计，历史分钟缺样时显示覆盖数。
   - **数据口径**：同合约 ΔOI 先用原生数量比较，再用起点权重汇总。CB 溢价采用 [CoinGlass 口径](https://www.coinglass.com/zh/pro/i/coinbase-bitcoin-premium-index)，直接用 Coinbase BTC-USD 与 Binance BTCUSDT 现货成交价计算百分比，实时要求两边成交时间接近，历史回填使用同一分钟的收盘价。晨报显示各所强平流连接覆盖，覆盖不足时将偏窄行情的强平活跃度标为待定。
   - **秒级成交回放**：Binance BTCUSDT 现货和永续的 `aggTrade` 保存触发前、收口前和收口后 5/15/60 秒摘要。回放显示主动净额和价格变化，断流或序号缺口显示缺样。可用 `source.trade_flow_enabled: false` 关闭两路成交流。
3. **贴合 UTC+8 作息的过夜风控闭环**
   - **01:00 自动推送 / `/check`**：**睡前「挂树风险」体检**（三所 7d OI 分位 + 4h 现货/合约背离 + CB 溢价趋势 + 散户/大户劈叉 + 费率基差），高危局直接提示空仓睡觉。
   - **07:00 自动推送 / `/night [小时]`**：**晨间「夜间复盘与拆对冲指南」**，定性昨晚属于「现货驱动真趋势」还是「合约洗盘出清」，汇总分所强平分布并给出多/空强平密集区作为白天拆对冲参考位。
   - 强平触发金额全天相同，夜间不再提高门槛，也不再静音实时推送。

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

`start.sh` 会在 `tmux` 守护会话中自动运行。进程异常退出后 5 秒重启；10 分钟内异常退出达到 3 次后，下一次启动不再请求交易所。向机器人发送 `/restart` 会清除限额并重新拉起。若这次暂停中的进程也马上退出，才停止自动重启。

---

## Telegram 交互指令

| 指令 | 说明 |
|---|---|
| `/check` | 立即做一次 BTC「挂树风险」体检（0~100 分） |
| `/night [小时]` | 查看近 N 小时复盘与拆对冲指南（默认 `6h`，例 `/night 8`） |
| `/status` | 查看三所总 OI、CB 溢价、各所费率、5m 主动流、安全护盾与日/夜阈值 |
| `/events` | 查看最近 5 次 BTC 强平脉冲与密集价格带 |
| `/set <参数> <值>` | 实时调参并持久化，例 `/set usd 1.5m bedtime 01:00`。用 `/set retest 15` 调整后续复测时长，`0` 关闭。 |
| `/reset [参数]` | 恢复 `config.yaml` 默认值 |
| `/restart` | 清除启动限额并重新启动。连续启动被暂停时，用它恢复交易所连接 |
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
#    服务已在运行时只读已保存的数据库，不再请求交易所
python btctrace.py --check
python btctrace.py --night 6

# 4. 查看历史事件并离线重播
python btctrace.py --list-events
python btctrace.py --replay latest
```
