#!/bin/bash
# Run the ontop bot with console output logged to a rotating file.
# Usage: ./run_bot.sh   (background: nohup ./run_bot.sh &)
cd /root/ontop
mkdir -p logs
LOG="logs/bot_$(date +%Y%m%d).log"

# Single-instance guard: refuse if a halwa.py process is already running
# (covers bots started before this lock existed), then take an exclusive
# kernel lock so no second instance can ever start, no matter who calls this.
if pgrep -f 'python3? -u halwa\.py$' >/dev/null 2>&1; then
  echo "[run_bot] refusing: halwa.py already running ($(pgrep -f 'python3? -u halwa\.py$' | tr '\n' ' '))" >> "$LOG"
  exit 1
fi
exec 9>/root/ontop/bot.lock
if ! flock -n 9; then
  echo "[run_bot] refusing: bot.lock is held by another starter" >> "$LOG"
  exit 1
fi

# load env vars (DISCORD_TOKEN etc.) from .env if present
if [ -f .env ]; then
  set -a; source .env; set +a
fi

echo "=== bot start $(date '+%F %T %Z') pid $$ ===" >> "$LOG"
exec .venv/bin/python -u halwa.py 2>&1 | while IFS= read -r line; do
  printf '%s | %s\n' "$(date '+%F %T')" "$line"
  printf '%s | %s\n' "$(date '+%F %T')" "$line" >> "$LOG"
done
