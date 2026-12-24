#!/usr/bin/env bash
# VM restart/replacement ke baad dobara chalao: alert listener unit install + enable + start.
# Watchdog cron bhi yehi script chalata hai agar service band mile.
set -e
cp /home/hatch/workspace/whatsapp-agent/wacli-alert-listener.service /etc/systemd/system/wacli-alert-listener.service
systemctl daemon-reload
systemctl enable wacli-alert-listener.service
systemctl restart wacli-alert-listener.service
sleep 2
systemctl --no-pager --full status wacli-alert-listener.service | head -12
