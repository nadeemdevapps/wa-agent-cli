#!/usr/bin/env bash
# VM restart/replacement ke baad dobara chalao: systemd unit install + enable + start.
# Pehle wacli-sync.service mein paths apne setup ke mutabiq badal lo
# (HOME, ExecStart ka daemon script path, proxy env agar chahiye).
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
cp "$DIR/wacli-sync.service" /etc/systemd/system/wacli-sync.service
systemctl daemon-reload
systemctl enable wacli-sync.service
# purana setsid supervisor band karo taake lock conflict na ho
"$DIR/wacli-sync-daemon.sh" stop || true
systemctl restart wacli-sync.service
sleep 12
systemctl --no-pager --full status wacli-sync.service | head -15
"$DIR/wacli-sync-daemon.sh" status | head -8
