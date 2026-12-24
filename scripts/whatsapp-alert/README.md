# WhatsApp real-time message alert

Sync daemon (`sync --follow --events`) ke NDJSON events mein message event
nahi aata, is liye real-time alert do hisson mein hai:

1. **`wacli-alert-listener.py`** (code, systemd service) — `wacli.db-wal`
   ki tabdeeli par foran jaagta hai, naye incoming DM messages nikaal kar
   `alerts/queue.jsonl` mein daalta hai (sender name + short preview,
   phone number/JID kabhi nahi). Groups/newsletters/bot/status ignore,
   group sirf mention par. Watermark state file mein rehta hai, purana
   backlog alert nahi hota, duplicate nahi aata.
2. **Muse hook `whatsapp-message-alert`** (tool hook, code nahi) —
   `hook-queue-check.sh` har 5 second queue check karta hai; naya alert ho
   to agent jaag kar main chat mein Roman Urdu alert deta hai.

Rules: alert only, kisi ko auto-reply nahi (Close Contact ko bhi nahi), chat
seen nahi hoti.

Install: `install-alert-listener.sh` (unit copy + enable + start).
VM restart/replacement ke baad watchdog cron yehi script dobara chalata
hai agar service band mile. Paths owner ke setup ke mutabiq hain
(`~/workspace/whatsapp-agent/`), env vars se badle ja sakte hain
(`WACLI_DB`, `WACLI_ALERT_QUEUE`, `WACLI_ALERT_STATE`, `WACLI_ALERT_LOG`).
