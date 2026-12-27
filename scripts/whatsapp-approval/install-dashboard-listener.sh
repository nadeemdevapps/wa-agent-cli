#!/usr/bin/env bash
# VM restart/replacement ke baad dobara chalao: dashboard listener unit
# install + enable + start. Watchdog cron ko bhi ye script chalana
# chahiye agar service band mile (APPROVAL_QUEUE.md dekho).
set -e
cp /home/hatch/workspace/whatsapp-agent/dashboard-listener.service /etc/systemd/system/dashboard-listener.service
systemctl daemon-reload
systemctl enable dashboard-listener.service
systemctl restart dashboard-listener.service
sleep 2
systemctl --no-pager --full status dashboard-listener.service | head -12
