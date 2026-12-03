#!/data/data/com.termux/files/usr/bin/bash
set -e

SESSION="btctrace"
DIR="$HOME/btctrace"
VENV="$HOME/venv/bin/activate"
ENV_FILE="$HOME/.btctrace.env"
FAIL_LIMIT=3
FAIL_WINDOW=600
FAIL_FILE="$DIR/.restart-failures"

if [ ! -f "$ENV_FILE" ]; then
  echo "❌ 找不到 $ENV_FILE，请先执行以下命令创建独立 Bot 环境变量："
  echo "cat << 'EOF' > ~/.btctrace.env"
  echo 'export BTCTRACE_TG_TOKEN="你的新Bot_Token"'
  echo 'export BTCTRACE_TG_CHAT_ID="你的Chat_ID"'
  echo '# 如需本地代理请取消下行注释:'
  echo '# export http_proxy="http://127.0.0.1:7890"'
  echo '# export https_proxy="http://127.0.0.1:7890"'
  echo "EOF"
  echo "chmod 600 ~/.btctrace.env"
  exit 1
fi

if [ "${1:-}" = "--loop" ]; then
  # shellcheck disable=SC1090
  source "$VENV"
  cd "$DIR"
  manual=1
  while true; do
    if [ "$manual" = 1 ]; then
      export BTCTRACE_MANUAL_START=1
      manual=0
    else
      unset BTCTRACE_MANUAL_START
    fi
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    echo "[$(date +%T)] 启动 BTCTrace..." | tee -a run.log
    set +e
    python btctrace.py 2>&1 | tee -a run.log
    status=${PIPESTATUS[0]}
    set -e
    if [ "$status" -eq 0 ] || [ "$status" -eq 130 ] || [ "$status" -eq 143 ]; then
      echo "[$(date +%T)] 进程已退出，5 秒后自动重启..." | tee -a run.log
      sleep 5
      continue
    fi
    now=$(date +%s)
    cutoff=$((now - FAIL_WINDOW))
    tmp="$FAIL_FILE.tmp"
    : > "$tmp"
    count=0
    if [ -f "$FAIL_FILE" ]; then
      while read -r ts; do
        case "$ts" in
          ""|*[!0-9]*) continue ;;
        esac
        if [ "$ts" -gt "$cutoff" ]; then
          echo "$ts" >> "$tmp"
          count=$((count + 1))
        fi
      done < "$FAIL_FILE"
    fi
    echo "$now" >> "$tmp"
    count=$((count + 1))
    mv "$tmp" "$FAIL_FILE"
    if [ "$count" -gt "$FAIL_LIMIT" ]; then
      echo "[$(date +%T)] 暂停中的进程也异常退出，停止自动重启。请查看 run.log 后重新执行 start.sh" | tee -a run.log
      exit 1
    fi
    echo "[$(date +%T)] 进程异常退出（$status），5 秒后自动重启..." | tee -a run.log
    if [ "$count" -ge "$FAIL_LIMIT" ]; then
      echo "[$(date +%T)] 已达自动重启上限。下一次启动不再请求交易所，向 Telegram 发送 /restart 即可恢复。" | tee -a run.log
    fi
    sleep 5
  done
fi

if ps -ef | grep -q "[b]tctrace.py" && tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "✅ BTCTrace 运行正常 (tmux: $SESSION)"
  if [ -f "$DIR/run.log" ]; then
    echo "--- 最近 3 条日志 ---"
    tail -n 3 "$DIR/run.log"
  fi
  exit 0
fi

echo "⚠️ 检测到 BTCTrace 未运行，正在启动..."
rm -f "$FAIL_FILE"
tmux kill-session -t "$SESSION" 2>/dev/null || true

tmux new-session -d -s "$SESSION" "bash \"$DIR/start.sh\" --loop"

echo "🚀 已在 tmux 后台启动！查看实时画面: tmux attach -t $SESSION"
