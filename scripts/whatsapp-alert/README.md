# WhatsApp real-time message alert

Sync daemon (`sync --follow --events`) ke NDJSON events mein message event
nahi aata, is liye real-time alert do hisson mein hai:

1. **`wacli-alert-listener.py`** (code, systemd service) — `wacli.db-wal`
   ki tabdeeli par foran jaagta hai, naye incoming DM messages nikaal kar
   `alerts/queue.jsonl` mein daalta hai (sender name + short preview,
   phone number/JID kabhi nahi). Newsletters/bot/status ignore; group
   ke aam messages bhi ignore, sirf @mention/quote-reply par alert
   (neeche dekho). Watermark state file mein rehta hai, purana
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

## Group mention / quote-reply alert (2026-12-24)

Group mein owner ko `@mention` ho ya us ke message par quote-reply ho
to alert aata hai; group ke aam messages kabhi alert nahi hote.
Debounce/batch/quote/seen-cancel/reply-cancel/timestamp (`time_pkt`)
rules DM walay hi hain. Alert mein `group` (group naam), `reasons`
(`mention`/`quote_reply`), `mention` aur `quote_reply` flags aate hain.

**Number/JID kabhi plaintext nahi:** apni identity repo, config ya env
mein nahi rakhi jati (purana `WACLI_OWN_JID` env khatam kar diya gaya).
Listener runtime par `session.db` ke `whatsmeow_device` row se apni
PN + LID JID derive karta hai (na mile to recent `from_me` messages ke
`sender_jid` se), sirf memory mein rakhta hai, 60s cache ke baad dobara
derive karta hai (re-pair par nayi identity khud pick ho jati hai).
Log mein sirf domains (`s.whatsapp.net`/`lid`) aate hain, state/queue
mein identity kabhi nahi jati. Mention `message_mentions` ki JID list
se exact normalized match hota hai (PN aur LID dono form); quote-reply
`quoted_sender_jid` apni identity honay se, ya `quoted_msg_id` usi
group mein apne `from_me` message se match honay se pehchana jata hai.
Preview mein `@<apna number>` `@owner` ban jata hai, kisi aur ka lamba
`@<digits>` bhi hata diya jata hai. Env sirf paths ke liye hai:
`WACLI_SESSION_DB` (default `wacli.db` ke saath wali `session.db`).

## Session band / revoke alert (2026-12-24)

Session revoke/logout (phone se linked device hata diya jaye) par wacli
sync store mein `SESSION_REVOKED` marker likhta hai aur sync daemon
fail-loop ke baghair ruk jata hai. Listener marker ko har 2 second
check karta hai (start par bhi, taake listener band honay ke doran
revoke ho to restart par khabar mile) aur usi queue/hook se ek hi
alert bhejta hai: **"WhatsApp session band ho gaya hai, re-pair
chahiye."** (`type: session_revoked`, `alert_text`, `time_pkt`).
Dedupe marker content ke hash se state file mein hota hai — restart ya
watchdog dobara chalaye to duplicate alert nahi aata. Re-pair par
marker hat jata hai aur dedupe reset ho jata hai, taake agli revocation
par phir alert aye. Queue ka akela writer listener hai; daemon sirf
rukta hai, alag alert nahi bhejta (duplicate se bachne ke liye).
Marker path env `WACLI_SESSION_REVOKED_FILE` se badla ja sakta hai
(default `wacli.db` ke saath wala `SESSION_REVOKED`).
Re-pair: `wacli auth logout` phir `wacli auth --phone <number>`, phone
par WhatsApp > Linked Devices > Link with phone number mein code daalo,
phir sync daemon start kar ke `connected` verify karo.

Test: `python3 -m unittest test_wacli_alert_listener` (simulated DB,
fake numbers — group aam message khamosh, PN/LID mention, quote-reply
dono tareeqay, batch/reply-cancel/seen-cancel, session dedupe/reset).

## Live handling window (2026-12-28, audit fixes same day)

owner kisi chat ki handling window de to `approval_queue.py live-on
--chat X --minutes N [--note "..."]` se `live-window.json` (0600, sirf
chat naam + hash + tier + expiry + note; number/JID kabhi nahi) banta
hai. Abhi live mode sirf `live_allowed` chat (Close Contact) ke liye hai,
baqi par `--force` lazmi. Us chat ke incoming par debounce zero hai:
listener message DB mein aate hi seen
(`chats mark-read --receipts --through-message-id <id>`) bhej kar
`live: true`, `live_note`, `seen_receipts`, `seen_latency_ms`,
`seen_failed`, `msg_id`, `incoming_ts` ke saath alert queue mein
daalta hai. Flush par chat-hash match lazmi hai — window switch ho
jaye to pehli chat ko ghalat seen/note nahi jata. Message pending ho
phir live-on ho to deadline foran recompute hoti hai. Kharab live
file listener nahi girati, expiry 240 minute clamp hai. Wajah: Muse
hook ka minimum poll 5 second hai, agent wake us se tez mumkin nahi —
seen listener khud karta hai. Seen path (2026-12-28): inotify DB/WAL
event par listener foran jaagta hai (purana 0.5s poll khatam), scan
mein live message milte hi seen sab se pehle, seedha daemon delegate
socket par (subprocess spawn nahi; socket na mile to subprocess
fallback). Daemon mein mark-read send-queue/pacer bypass karta hai.
Measured: DB insert se seen socket tak 0.61ms (synthetic), Own Secondary par
socket roundtrip median 0.77ms. WhatsApp network se sender ke phone
tak blue ticks ka waqt hamaray control mein nahi. Adaptive delay:
start total 15s tak, continuous total 3-6s (detail approval README).
Live alert seen par kabhi cancel nahi hota — listener ka apna seen
ho ya owner ka phone seen, alert queue hota hai (2026-12-28 audit
fix: pehle 12 live seen mein sirf 1 alert pohancha tha). Scan ke waqt
live tha to window expire/switch honay par bhi alert jata hai; note
sirf tab jab window ab bhi usi chat ki ho (`live_window_active`).
owner khud reply kar de to cancel ki jagah `live_observe` alert
(`own_replied: true`, alert_text mein saaf ke jawab na do) taake
agent context update kare. Mode observe (default) mein har incoming
`live_observe` alert hai; reply mode mein aam live alert. Window
expiry/`live-off` par khatam, aam 45/15s debounce waisa hi rehta hai.
receipts=0 aam tor par matlab chat pehle se read thi (phone seen).
Env: `WACLI_LIVE_WINDOW_FILE`, `WACLI_BIN`, `WACLI_DELEGATE_SOCKET`.
