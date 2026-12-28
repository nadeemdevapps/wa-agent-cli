#!/usr/bin/env bash
# Install + enable + start the alert listener systemd unit. Idempotent: safe to
# re-run after a VM restart/replacement or a fresh clone anywhere.
# Run as root (or with sudo, preserving env). Overrides:
#   WHATSAPP_AGENT_STATE_DIR  state dir (default ~/.local/state/whatsapp-agent)
#   WACLI_BIN                 wacli binary (default <repo>/wacli)
# Optional owner settings go in $WHATSAPP_AGENT_STATE_DIR/whatsapp-agent.env
# (systemd EnvironmentFile syntax), e.g. WACLI_ALERT_IMPORTANT_NAMES.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$DIR/../.." && pwd)"
STATE_DIR="${WHATSAPP_AGENT_STATE_DIR:-$HOME/.local/state/whatsapp-agent}"
WACLI_BIN="${WACLI_BIN:-$REPO_DIR/wacli}"
mkdir -p "$STATE_DIR/alerts" "$STATE_DIR/logs"
chmod 700 "$STATE_DIR" 2>/dev/null || true
sed -e "s|@HOME@|$HOME|g" -e "s|@SCRIPT_DIR@|$DIR|g" \
    -e "s|@REPO_DIR@|$REPO_DIR|g" -e "s|@STATE_DIR@|$STATE_DIR|g" \
    -e "s|@WACLI_BIN@|$WACLI_BIN|g" \
    "$DIR/wacli-alert-listener.service" > "/etc/systemd/system/wacli-alert-listener.service"
systemctl daemon-reload
systemctl enable wacli-alert-listener.service
systemctl restart wacli-alert-listener.service
sleep 2
systemctl --no-pager --full status wacli-alert-listener.service | head -12
