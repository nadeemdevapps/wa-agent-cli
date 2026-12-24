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

## Debounce (2026-12-24, owner approved)

Alert foran nahi jata: aam chat 45s, important contact (Close Contact, naam
`🫠`/`Close Contact` se pehchani jati hai, number kabhi record nahi) 15s.
Naya message timer reset karta hai, pehle message se max 2 minute cap,
ek chat ke kai messages ek batched alert mein jate hain. Window mein
owner khud reply kar de ya message seen kar le to alert bilkul cancel.
Quote-reply mein sirf asal reply text alert hota hai, quote alag
`quoted` field mein jata hai (DB `display_text` quote mila kar deta hai).
Alert mein message ka waqt `time_pkt` bhi shamil hota hai.
Pending batches state file mein rehte hain (chat sirf hash se, JID/number
nahi), restart par recover ho jate hain. Env se badla ja sakta hai:
`WACLI_ALERT_DEBOUNCE_SECS`, `WACLI_ALERT_IMPORTANT_DEBOUNCE_SECS`,
`WACLI_ALERT_MAX_DEBOUNCE_SECS`, `WACLI_ALERT_IMPORTANT_NAMES`.
