#!/data/data/com.termux/files/usr/bin/bash

SESSION="btctrace"
DIR="$HOME/btctrace"

if ps -ef | grep -q "[b]tctrace.py" && tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "✅ BTCTrace 监控运行正常 (tmux: $SESSION)"
  if [ -f "$DIR/run.log" ]; then
    echo "--- 最近 3 条日志 ---"
    tail -n 3 "$DIR/run.log"
  fi
else
  echo "⚠️ 检测到 BTCTrace 未运行或已挂掉，正在尝试重启..."
  "$DIR/start.sh"
fi
