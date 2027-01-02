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
2. **an agent hook (e.g. `whatsapp-message-alert`)** (tool hook, code nahi) —
   `hook-queue-check.sh` har 5 second queue check karta hai; naya alert ho
   to agent jaagta hai. Routing (2027-01-02, on-demand): routine
   drafts approval queue mein record hote hain lekin khud se kahin
   forward nahi hote — na side chat, na main chat. Owner jab side
   chat mein mange to wahan pending drafts/unanswered chats compact
   card mein dikhte hain aur owner "bhej do / edit / reject" kehta
   hai; ek important contact hamesha main chat mein manage hota hai,
   us ka kuch side chat mein nahi jata; urgent items (session
   revoke, live failure) bhi main chat mein. Deployed hook ka
   prompt personal hota hai (asli naam/chat ids ke saath), is liye repo
   mein sirf generic template hai: `hook-prompt.txt` (pehli line
   `HOOK_PROMPT_VERSION:` marker, placeholders `<SIDE_CHAT_ID>`,
   `<MAIN_CHAT_ID>`, `<IMPORTANT_CONTACT>` waghera apni setup se badlo).
   Watchdog cron har 5 minute deployed script ka sha256 is folder ki
   script se aur deployed prompt ka sirf marker version template ke
   marker se compare kar ke drift report karta hai — prompt lafz-ba-lafz
   kabhi match nahi hoga kyun ke deployed personal hai aur template
   generic. Hook rules badlo to template aur deployed prompt dono ka
   marker saath badlo.

Rules: alert only, kisi ko auto-reply nahi (close contact ko bhi nahi), chat
seen nahi hoti.

Install: `install-alert-listener.sh` (unit render + enable + start;
idempotent, kisi bhi clone path par chalta hai, root/sudo chahiye).
State `$WHATSAPP_AGENT_STATE_DIR` mein rehta hai (default
`~/.local/state/whatsapp-agent`); owner settings
`$WHATSAPP_AGENT_STATE_DIR/whatsapp-agent.env` mein rakho (systemd
EnvironmentFile syntax), maslan
`WACLI_ALERT_IMPORTANT_NAMES=Close Contact,Family Member` — apne
important contacts ke exact saved naam khud set karo, default khaali
hai. Baqi paths env vars se badle ja sakte hain (`WACLI_DB`,
`WACLI_ALERT_QUEUE`, `WACLI_ALERT_STATE`, `WACLI_ALERT_LOG`,
`WACLI_BIN`).

## Debounce (2026-12-24, owner-approved)

Alert foran nahi jata: aam chat 45s, important contacts 15s.
Important pehchan ka pakka tareeka `tiers.json` entry ka
`"important": true` + `chat_hash` hai — chat ID ka one-way
fingerprint (`sha256(jid)[:16]`), jo saved naam badalne se nahi
toot-ta aur number kahin record nahi hota (detail:
`scripts/whatsapp-approval/README.md`). Listener tiers file
`WACLI_TIERS_FILE` se, warna script ke saath wali ya state dir
(`$WHATSAPP_AGENT_STATE_DIR`) wali `tiers.json` se parhta hai.
`WACLI_ALERT_IMPORTANT_NAMES` (exact saved naam, default khaali)
sirf fallback hai. Har alert mein `chat_hash` bhi jata hai taake
agent tier/routing naam ke bajaye fingerprint se resolve kare.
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
hai. Abhi live mode sirf `live_allowed` chat (close contact) ke liye hai,
baqi par `--force` lazmi. Us chat ke incoming par debounce zero hai:
listener message DB mein aate hi seen
(`chats mark-read --receipts --through-message-id <id>`) bhej kar
`live: true`, `live_note`, `seen_receipts`, `seen_latency_ms`,
`seen_failed`, `msg_id`, `incoming_ts` ke saath alert queue mein
daalta hai. Flush par chat-hash match lazmi hai — window switch ho
jaye to pehli chat ko ghalat seen/note nahi jata. Message pending ho
phir live-on ho to deadline foran recompute hoti hai. Kharab live
file listener nahi girati, expiry 240 minute clamp hai. Wajah: the agent
hook ka minimum poll 5 second hai, agent wake us se tez mumkin nahi —
seen listener khud karta hai. Seen path (2026-12-28): inotify DB/WAL
event par listener foran jaagta hai (purana 0.5s poll khatam), scan
mein live message milte hi seen sab se pehle, seedha daemon delegate
socket par (subprocess spawn nahi; socket na mile to subprocess
fallback). Daemon mein mark-read send-queue/pacer bypass karta hai.
**Seen asal faida hai:** listener agent wake ka intezar kiye baghair
seen bhejta hai — production median ~174ms, range 163-471ms. ~1ms
wala number sirf pehle-se-read case hai jahan seen bhejna hi nahi
para; wo asal seen latency nahi hai. WhatsApp network se sender ke
phone tak blue ticks ka waqt hamaray control mein nahi. Adaptive
delay (target, guarantee nahi): conversation start total 15s tak
mumkin hai; continuous ka target 3-6s hai lekin pipeline akeli
~5.1s hai aur hook wake 0-5s (ausatan 2.5s) + agent waqt mila kar
end-to-end aksar 3-6s se upar jata hai (detail approval README).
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

## Alert/seen reliability (2026-12-28 HIGH fixes)

**Seen non-blocking:** seen alag worker thread mein jata hai (scan ke
pre-pass mein enqueue, burst mein latest message tak ek hi job
coalesce), socket timeout 8s se 2s (`WACLI_SEEN_TIMEOUT_SECS`). Flush
sirf 300ms grace (`WACLI_SEEN_GRACE_MS`) result ka wait karta hai;
warna alert `seen_pending: true` ke saath foran jata hai aur failure
baad mein `seen_failed` follow-up alert se pohanchti hai. 500-row
scan cap hit ho to foran dobara scan hota hai.

**receipts=0 verify:** DB read-state message ko cover kare to phone
seen pehle tha — success (`seen_verified: true`), failure nahi. Cover
na ho to worker ek foran retry karta hai, phir `seen_failed: true`
alert mein jata hai aur seen retry queue (state file mein chat hash +
msg_id, number/JID kabhi nahi) mein par jata hai: backoff 30s se
600s tak, expiry 30 minute (`WACLI_SEEN_RETRY_EXPIRY_SECS`), retry
sirf tab jab live window ab bhi usi chat ki ho (disconnect ke baad
connected hotay hi seen ho jata hai; window switch par ghalat chat
ko seen nahi jata).

**Alert payload:** har alert mein deterministic `alert_id` (dedupe),
`type`/`kind` (`message`/`live_observe`/`seen_failed`/
`session_revoked`), `mode` + `live_mode` (observe/reply),
`seen_failed`, `seen_pending`, `seen_verified` pakkay fields hain.

**Queue durability:** listener append queue lock (`queue.jsonl.lock`
flock, hook ke saath shared) ke andar ek hi `write()` mein hota hai;
crash ki partial line agli append par newline se alag ho jati hai,
corrupt line listener/hook dono tolerate karte hain, aur crash ke
baad re-flush `alert_id` dedupe se duplicate nahi daalta. Hook ack
wake ke **baad** karta hai: wake fail ho to alert queue mein rehta
hai aur agli poll dobara wake karti hai (wahi `alert_id`, agent
duplicate pehchan le); offset corrupt ho ya queue truncate ho gayi ho
to offset 0 se parha jata hai — queued alert skip kabhi nahi, ack
shuda ids dedupe ho jate hain. Wake ke darmiyan aya naya alert ack
ke baad tail mein mehfooz rehta hai. 50 se zyada alerts par pehle 50
full, baqi `more` count + `more_summary` (sender/preview/time/ids)
mein jate hain, content drop nahi hota. Corrupt lines
`corrupt_lines` count ke saath wake hoti hain.

**Heartbeat + singleton:** listener har loop par
`alerts/listener-heartbeat.json` (`WACLI_ALERT_HEARTBEAT`) mein
timestamp/pid/watermark likhta hai (watchdog atak gaya listener
pehchan sakay) aur `alerts/listener.lock` (`WACLI_ALERT_LOCK`) par
flock singleton rakhta hai — doosra instance exit kar jata hai
(`--once` bhi, daemon chal raha ho to). Hook queue path
`WACLI_ALERT_QUEUE` env se badla ja sakta hai (tests ke liye).
