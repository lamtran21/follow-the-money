#!/usr/bin/env bash
# demo_down.sh: stop the local demo started by demo_up.sh. Containers with data (ftm-atlas, ftm-neo4j, redpanda) keep running.
cd "$(dirname "$0")/.."
docker stop spark-live spark-replay 2>/dev/null || true
/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { \$_.ProcessId -ne \$PID -and \$_.CommandLine -match 'live_listener|replay_producer|replay_bybit|streamlit' } | ForEach-Object { Stop-Process -Id \$_.ProcessId -Force }" 2>/dev/null || true
echo "stopped Spark jobs, listener and dashboard"
