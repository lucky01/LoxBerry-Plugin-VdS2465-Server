#!/bin/bash
# Start/stop helper for the VdS 2465 daemon. Always runs the daemon as user "loxberry".
PLUGIN=vds2465
LBHOME="${LBHOMEDIR:-$(getent passwd loxberry | cut -d: -f6)}"
BIN="$LBHOME/bin/plugins/$PLUGIN"
LOGDIR="$LBHOME/log/plugins/$PLUGIN"
PIDFILE="$LOGDIR/vds2465d.pid"

if [ "$(id -u)" = "0" ]; then
    exec su -s /bin/bash loxberry -c "$0 $*"
fi

mkdir -p "$LOGDIR"

running() {
    [ -f "$PIDFILE" ] || return 1
    local pid; pid=$(cat "$PIDFILE" 2>/dev/null)
    [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && grep -q vds2465d "/proc/$pid/cmdline" 2>/dev/null
}

case "$1" in
  start)
    if running; then echo "already running"; exit 0; fi
    cd "$BIN" || exit 1
    nohup python3 "$BIN/vds2465d.py" >> "$LOGDIR/stdout.log" 2>&1 &
    sleep 1
    running && echo "started" || { echo "start failed - see log"; exit 1; }
    ;;
  stop)
    if running; then
        kill "$(cat "$PIDFILE")"
        for i in 1 2 3 4 5 6 7 8 9 10; do running || break; sleep 0.5; done
        running && kill -9 "$(cat "$PIDFILE")"
    fi
    echo "stopped"
    ;;
  restart)
    "$0" stop; "$0" start
    ;;
  status)
    running && echo "running" || { echo "stopped"; exit 3; }
    ;;
  *)
    echo "Usage: $0 {start|stop|restart|status}"; exit 2
    ;;
esac
