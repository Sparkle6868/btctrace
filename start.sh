#!/data/data/com.termux/files/usr/bin/bash
set -e

SESSION="btctrace"
DIR="$HOME/btctrace"
VENV="$HOME/venv/bin/activate"
ENV_FILE="$HOME/.btctrace.env"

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

if ps -ef | grep -q "[b]tctrace.py" && tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "✅ BTCTrace 运行正常 (tmux: $SESSION)"
  if [ -f "$DIR/run.log" ]; then
    echo "--- 最近 3 条日志 ---"
    tail -n 3 "$DIR/run.log"
  fi
  exit 0
fi

echo "⚠️ 检测到 BTCTrace 未运行，正在启动..."
tmux kill-session -t "$SESSION" 2>/dev/null || true

tmux new-session -d -s "$SESSION" "bash -c '
  source \"$VENV\"
  cd \"$DIR\"
  while true; do
    source \"$ENV_FILE\"
    echo \"[\$(date +%T)] 启动 BTCTrace...\" | tee -a run.log
    python btctrace.py 2>&1 | tee -a run.log
    echo \"[\$(date +%T)] 进程已退出，5 秒后自动重启...\" | tee -a run.log
    sleep 5
  done
'"

echo "🚀 已在 tmux 后台启动！查看实时画面: tmux attach -t $SESSION"
