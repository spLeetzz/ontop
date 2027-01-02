#!/bin/bash
# External watchdog for the ontop bot. Run from cron every 5 min.
# 1) If the process is dead, start it.
# 2) If the in-bot watchdog heartbeats stopped (log stale 15+ min), restart it.
LOGDIR=/root/ontop/logs
LOG="$LOGDIR/bot_$(date +%Y%m%d).log"
stamp() { date +%s; }

PID=$(pgrep -f 'python -u halwa.py' | head -1)
if [ -z "$PID" ]; then
  echo "$(date '+%F %T') [ext-watchdog] process dead — starting" >> "$LOG"
  /usr/local/bin/bot run
  exit 0
fi

# Newest bot log line timestamp; restart if nothing logged in 15 min.
LAST=$(tail -1 "$LOG" 2>/dev/null | cut -d' ' -f1-2)
if [ -n "$LAST" ]; then
  AGE=$(( $(date +%s) - $(date -d "$LAST" +%s 2>/dev/null || echo 0) ))
  if [ "$AGE" -gt 900 ]; then
    echo "$(date '+%F %T') [ext-watchdog] no log activity for ${AGE}s — restarting (pid $PID)" >> "$LOG"
    /usr/local/bin/bot restart
  fi
fi
