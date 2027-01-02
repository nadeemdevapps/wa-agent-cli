# wa-agent-cli features (nadeemdevapps/wa-agent-cli)

Ye fork upstream [openclaw/wacli](https://github.com/openclaw/wacli) par
based hai. Upstream se jo extra features add hue hain, un ki mukammal
documentation yahan hai taake repo kahin aur clone kar ke kaam wahi se
continue ho sake. Har feature ki detail us ki apni doc mein bhi hai.

> **Privacy/security:** Session files (`~/.local/state/wacli/` —
> `session.db`, `wacli.db`, LOCK, HEARTBEAT) account login ke barabar
> hain. Ye kabhi git, backup ya shared folder mein nahi jani chahiye.
> Repo mein koi secret, session ya phone number nahi hai. Unofficial
> linked-device use par WhatsApp ban ka risk real hai, kabhi zero nahi —
> bulk/cold/spam behaviour se bacho.

## 1. Missed call — `wacli call`

1:1 WhatsApp voice call lagata hai vendored meowcaller stack se
(`internal/meowcaller`, MIT). Mic/speaker nahi hai, audio nahi jata —
ring/signaling ke liye hai (missed-call purpose). Detail: [call.md](call.md),
history: [calls.md](calls.md).

```bash
wacli call <number> [--ring-seconds 20] [--count 1] [--interval 1s] [--hangup-on-answer=true] [--stop-on-reply=true] [--json]
```

- `--ring-seconds` (default 20, max 300): jawab na aye to itni dair ring
  kar ke kaat do. Chhoti value (5–8s) missed-call loops ke liye.
- `--count` (default 1, max 100) + `--interval` (default 1s, max 60s):
  missed-call loop ek hi command mein, har call ki progress `[i/N]` ke
  saath live print hoti hai, aakhir mein `done: N/N calls completed`.
  Ctrl+C current call kaat kar loop rok deta hai.
- `--stop-on-reply` (default true): **auto-stop** — loop chalte hue
  dusray banday ka koi bhi message aa jaye to current call foran kaat kar
  loop wahin ruk jata hai, mazeed calls nahi jatin. Matlab maqsad pura,
  banda chat mein aa gaya. Outcome `reply_received` aur aakhir mein
  `stopped: peer replied, X/N calls completed` print hota hai. Calls ke
  darmiyan (interval mein) ya sync slot ke intezaar mein aya reply bhi
  loop rok deta hai. Loop shuru honay se pehle ke puranay (offline
  backlog walay) messages loop nahi rokte. Band karna ho to
  `--stop-on-reply=false`, phir poora `--count` ring hoga chahe reply
  aa jaye.
- `--hangup-on-answer` (default true): uthate hi kaat do.
- **Sync daemon chal raha ho to call usi ko delegate hoti hai** (section
  3): sync process connect honay se pehle meowcaller hook lagata hai, is
  liye call pehle se live connection par foran ring karti hai — daemon
  rokna nahi parta, fresh connect ke 5–10s bhi nahi lagte, aur call ke
  dauraan message sync/alerts chalte rehte hain (call ka apna slot hai,
  send queue block nahi hoti; ek waqt mein ek hi call loop). Daemon purani
  build ka ho to `unsupported send kind "call"` par command restart ka
  kehti hai — upgrade ke baad daemon naye binary se restart karo. Voice
  hook sync mein install na ho sake to sync `call_delegation_unavailable`
  warning de kar chalta rehta hai, sirf call delegation band hoti hai.
- Daemon na chal raha ho to command khud store lock le kar connect karti
  hai (pehli ring se pehle kuch seconds lagte hain).
- Outcomes: `answered`, `timeout`, `ended`, `interrupted`,
  `reply_received`. `--json` par
  har event NDJSON (`index`/`total` ke saath).
- Hadd: sandbox mein UDP blocked hai, is liye answered call "connecting"
  par rehti hai, audio nahi hota. Ring asal phone par jati hai.
- Repeated missed calls ban risk barhati hain — count/timing soch kar.

## 2. Batch send — `wacli send batch`

Ek hi connection par ek recipient ko bohat saare text messages.
Detail: [send.md](send.md).

```bash
wacli send batch --to RECIPIENT [--file PATH] [--interval 1s] \
  [--no-confirm] [--validate-at-end] [--validate-wait 15s] [--preview]
printf 'hi\nhi\n' | wacli send batch --to 1234567890 --interval 1s
```

- Messages `--file` se ya stdin se, ek line = ek message, blank lines
  ignore. Cap 5 MiB / 1,000 messages, `--interval` default 1s, min 100ms.
- Default mode: har message ki WhatsApp confirmation ka wait (takreeban
  3s/message pace ho sakta hai), failure par batch ruk jata hai aur sent
  count report hota hai.
- `--no-confirm`: confirmation wait kiye baghair interval par dispatch
  (100–1,000 loops ke liye), max 32 in-flight, failures aakhir mein list.
  Server phir bhi pace/reject kar sakta hai.
- `--validate-at-end`: aakhir mein accepted/delivered/read/pending/failed
  report (`--validate-wait` default 15s).
- Sync daemon chal raha ho to batch usi process ko delegate ho jata hai
  (daemon same build ka hona chahiye `--no-confirm`/`--validate-at-end`
  ke liye).

## 3. Sync daemon — `scripts/whatsapp-daemon/`

Real-time sync ke liye ek always-running `sync --follow` process poore
account ke liye (per-chat nahi). `sync --once` 30s khamoshi par nikal
jata hai aur backlog late aye to purana data "synced" keh deta hai —
daemon is maslay ka hal hai.

Files: `wacli-sync-daemon.sh` (supervisor), `wacli-sync.service`
(systemd unit), `install-sync-service.sh` (unit install + enable + start).

```bash
scripts/whatsapp-daemon/wacli-sync-daemon.sh start|stop|restart|status|health|logs
scripts/whatsapp-daemon/install-sync-service.sh   # systemd se hamesha-on
```

- Supervisor sync child ko auto-restart karta hai, heartbeat file
  (`~/.local/state/wacli/HEARTBEAT`) fresh rehti hai; `status` pid,
  child, heartbeat, connected-state aur log tail dikhata hai.
- **Disconnect recovery (2026-12-26 fix):** pehle child
  `--max-reconnect 0` (unlimited) se chalta tha; websocket EOF ke baad
  wahi process "reconnecting" mein atka rehta aur kabhi recover nahi
  hota tha, sirf 30-minute watchdog fresh start karta tha. Ab do hisse
  hain: (1) child `--max-reconnect 2m` se chalta hai — har failed
  reconnect attempt `reconnect_attempt_failed` event mein error
  (websocket close code samet, number/JID redacted) aur next delay ke
  saath log hota hai, aur 2 minute disconnected rehne par child
  `reconnect_gave_up` event de kar exit kar jata hai taake supervisor
  fresh start kare (fresh process reliably connect hota hai).
  (2) Safety net: sync har 15s store mein `CONNECTED_STATE` likhta hai
  (`state=connected|disconnected since=… updated=…`, koi identifier
  nahi). Supervisor poll karta hai; disconnected 180s se zyada rahe,
  file 90s se update na ho, ya file hi na mile to child kill karke
  fresh restart. HEARTBEAT is kaam ke liye istemal nahi hota — wo
  activity marker hai, quiet healthy session wahan stale lag sakta hai.
  Restart backoff 5s se double ho kar 300s cap hai; har recovery cycle
  kam az kam reconnect deadline jitna lamba hai, is liye fail-loop
  WhatsApp ko hammer nahi karta.
- VM/machine restart (takreeban har 30 minute observed) ke baad systemd
  service (`Restart=always`) daemon dobara utha deti hai — units
  machine replacement par gayab ho sakti hain, to dono install script
  dobara chalao (`install-sync-service.sh` +
  `scripts/whatsapp-alert/install-alert-listener.sh`) aur
  `systemctl is-active wacli-sync.service wacli-alert-listener.service`
  se verify karo. Watchdog cron har 30 minute health check kar ke band
  mile to restart + `connected` verify karta hai, healthy ho to khamosh.
- Env overrides: `WACLI_BIN`, `WACLI_STORE_DIR`, `WACLI_SYNC_PRESENCE`
  (normal|quiet), `WACLI_SYNC_STALE_THRESHOLD`,
  `WACLI_SYNC_MAX_RECONNECT` (default `2m`),
  `WACLI_SYNC_STUCK_SECONDS` (default `180`), `WACLI_SYNC_LOG`.
- Session revoke ho jaye (phone se logout) to daemon fail-loop nahi
  chalata; alert listener `SESSION_REVOKED` marker dekh kar queue se
  "session band ho gaya hai, re-pair chahiye" alert bhejta hai
  (section 4, dedupe ke saath). Dobara pair karna parta hai:
  `wacli auth logout` phir `wacli auth --phone <number>` aur phone par
  WhatsApp > Linked Devices > Link with phone number mein code daalo.
- Phone par WhatsApp har 14 din mein ek dafa khulna chahiye, warna
  linked device disconnect ho jata hai.

## 4. Real-time message alert — `scripts/whatsapp-alert/`

Naya incoming message aye to agent ko seconds mein khabar mile.
Detail: `scripts/whatsapp-alert/README.md`.

Do hisse hain:

1. **`wacli-alert-listener.py`** (systemd service) — sync events mein
   message event nahi aata, is liye listener `wacli.db-wal` ki tabdeeli
   par jaagta hai, naye incoming DM pending batch mein rakhta hai, aur
   debounce ke baad `alerts/queue.jsonl` mein alert daalta hai
   (sender name + short preview; number/JID kabhi nahi, chat hash se).
2. **Hook** (`hook-queue-check.sh`) — har 5 second queue check karta hai,
   naya alert ho to agent jaag kar chat mein alert deta hai.

Rules (2026-12-24, owner-approved):

- **Debounce:** aam chat 45s, important contact 15s. Naya message timer
  reset, pehle message se max 2 minute cap, kai messages ek batched alert.
- **Reply/seen cancel:** window ke andar khud reply kar do ya message
  seen kar lo to alert bilkul cancel — koi "parh liya, reply pending"
  wording nahi.
- **Quote fix:** quote-reply mein sirf asal reply text alert hota hai.
  DB ka `display_text` quote mila kar deta hai (`"> quoted\nreply"`),
  asal reply `text` field mein hai; quote alag `quoted` field mein jata
  hai taake alert mein wazeh ho "aap ke ... ke jawab mein".
- **Timestamp:** alert mein message ka waqt `time_pkt` (Asia/Karachi).
- Reactions, revoked/deleted, newsletters/bot/status ignore. Purana
  backlog alert nahi hota.
- **Group mention/quote-reply (2026-12-24):** group ke aam messages
  alert nahi hote; sirf owner ko `@mention` ho ya us ke message par
  quote-reply ho to alert aata hai, upar walay debounce/batch/quote/
  seen-cancel/reply-cancel/timestamp rules ke saath. Alert mein `group`,
  `reasons` (`mention`/`quote_reply`) aur dono flags aate hain.
  **Number/JID kabhi plaintext nahi** — repo/config/env mein nahi
  (purana `WACLI_OWN_JID` env khatam). Listener apni PN + LID identity
  runtime par `session.db` ke `whatsmeow_device` row se derive karta
  hai (na mile to recent `from_me` messages se), sirf memory mein
  rakhta hai (60s cache), log mein sirf domains, state/queue mein
  identity kabhi nahi. Mention `message_mentions` JID list se exact
  normalized match (PN/LID dono); quote-reply `quoted_sender_jid` apni
  identity se ya `quoted_msg_id` ke apne `from_me` message se match se
  pehchana jata hai. Preview mein `@<apna number>` `@owner` ban jata
  hai, kisi aur ka lamba `@<digits>` bhi hata diya jata hai.
- **Session band/revoke alert (2026-12-24):** revoke/logout par wacli
  store mein `SESSION_REVOKED` marker likhta hai aur sync daemon
  fail-loop ke baghair ruk jata hai. Listener marker har 2s (aur start
  par) check kar ke usi queue/hook se ek hi alert bhejta hai:
  "WhatsApp session band ho gaya hai, re-pair chahiye."
  (`type: session_revoked`). Dedupe marker content hash se state mein
  hota hai, restart/watchdog par duplicate nahi; re-pair par marker
  hatne se dedupe reset, agli revocation par phir alert. Queue ka
  akela writer listener hai, daemon alag alert nahi bhejta.
- Alert only — kisi ko auto-reply nahi, chat seen nahi hoti.
- Env: `WACLI_DB`, `WACLI_ALERT_QUEUE`, `WACLI_ALERT_STATE`,
  `WACLI_ALERT_LOG`, `WACLI_ALERT_DEBOUNCE_SECS`,
  `WACLI_ALERT_IMPORTANT_DEBOUNCE_SECS`, `WACLI_ALERT_MAX_DEBOUNCE_SECS`,
  `WACLI_ALERT_IMPORTANT_NAMES`, `WACLI_SESSION_DB`,
  `WACLI_SESSION_REVOKED_FILE` (aakhri do sirf paths hain, identity nahi).
- Install: `scripts/whatsapp-alert/install-alert-listener.sh`.

## 5. Typing indicator pipeline — `scripts/whatsapp-send/`

Jab the agent owner ki taraf se reply bheje to seedha `send text` nahi —
`whatsapp-send.py` wrapper chalata hai taake sequence insaan jaisa lage:
**seen (`chats mark-read --receipts`) → chhota pause → typing indicator
(`presence typing`) → message lambai ke hisaab se wait → `send text` →
`presence paused`**. Multiple bubbles hon to har bubble se pehle alag
typing indicator. Detail: `scripts/whatsapp-send/README.md`.

```bash
scripts/whatsapp-send/whatsapp-send.py --to 1234567890 \
  --message "ok ge" --message "kal bata deta hu"
printf 'pehla\ndoosra\n' | scripts/whatsapp-send/whatsapp-send.py \
  --to 1234567890 --stdin-lines
scripts/whatsapp-send/whatsapp-send.py --to 1234567890 \
  --message "test" --dry-run   # commands + durations print, kuch nahi jata
```

- **Auto-reply nahi hai** — sirf jab owner reply bhejne ka kahe, personal
  chats (close contacts samait) mein bhi yehi rule. Alert listener is se alag hai.
- Typing duration: `1.2s + lambai/12 chars-per-sec`, ±20% jitter, **12s
  cap** (`--min-typing`/`--max-typing`/`--chars-per-sec`). 8s se lamba ho
  to indicator refresh. Seen ke baad ~1s pause, bubbles ke darmiyan ~0.7s.
- `--to` phone/JID rakho (`presence` naam nahi leta); naam ho to
  `--presence-to` mein phone/JID do. `--reply-to` pehle bubble par quote
  lagata hai, `--no-seen` mark-read skip karta hai.
- Failure policy: seen/typing/paused fail ho to warning ke saath message
  phir bhi jata hai (`--strict` par send se pehle ruk jata hai); send fail
  ho to paused bhej kar ruk jata hai, baaki bubbles nahi jate.
- Teeno commands sync daemon ko delegate hote hain, daemon band nahi karna
  parta. Latency (2026-12-28): daemon recipient warmup (registration +
  user-info, 2 network round-trip) har presence/send par karta tha —
  har step 0.5-1.2s. Ab warmup 15 minute cache hota hai (failures cache
  nahi hotay), presence send-queue bypass karti hai, aur live pipeline
  mein paused `--paused-nonblocking` se detached jata hai. test number par
  continuous 1 bubble pipeline 3.79s -> 0.97s, 2 bubbles 6.0s -> 1.82s.
  Daemon `--presence-mode quiet` mein hai (online nahi dikhta);
  typing delegation code mein block nahi, lekin recipient ko typing dikhna
  pehle asal reply par live confirm hoga. Group JID par typing try hota
  hai, live verify nahi hua.
- Test: `cd scripts/whatsapp-send && python3 -m unittest test_whatsapp_send`
  (simulated runner, 11 tests — sequence, har bubble par typing, failure
  cases, duration cap; koi asal WhatsApp call nahi).

## 6. Level 2 approval queue — `scripts/whatsapp-approval/`

Level 1 sirf alert tha; Level 2 mein naya message aye to alert ke saath
reply draft bhi banta hai, owner main chat mein approve/edit/reject
karta hai, approve par hi typing pipeline (section 5) se jata hai.
**Auto-reply nahi hai.** Detail: `scripts/whatsapp-approval/README.md`.

- **Hook ki hadd:** hook sirf bash poll + wake hai, draft nahi bana
  sakta. Draft wake honay wala main-chat agent banata hai (hook prompt
  mein flow likha hai); script sirf tiers, queue aur status sambhalta hai.
- **Contact tiers (`tiers.json`, number/JID kabhi nahi — naam/alias ya
  `chat_hash` se match):** `approval_only` (close contacts/family —
  draft ban sakta hai lekin har reply par explicit approval, serious/
  emotional par draft bhi owner ki hidayat ke baghair nahi, TTL 6h),
  `draft` (default DM — alert + draft, approve/edit/reject, TTL 12h),
  `alert_only` (groups, unknown sender — sirf alert, `add` refuse
  karta hai). Resolution: hash entry → group check → own-number guard
  → exact naam entry → unknown sender → default. `chat_hash` chat ID
  ka one-way fingerprint hai (`sha256(jid)[:16]`): saved naam/emoji
  badalne par bhi tier aur routing sahi rehti hai, number kabhi
  record nahi hota. `"important": true` + `chat_hash` wali entry ko
  alert listener fingerprint se pehchan kar 15s debounce deta hai;
  har alert payload mein `chat_hash` jata hai. Tareeka:
  `scripts/whatsapp-approval/README.md`.
- **Queue (`approval-queue.jsonl`, 0600, lock + atomic rewrite):** ek
  line = ek draft (`aq-xxxxxx`, chat naam, incoming previews/quoted,
  draft bubbles, revision, expiry, history). Status:
  `pending → approved → sending → sent|failed`, ya `rejected|expired`.
  Edit sirf pending/failed par, dobara approval chahiye. TTL par stale
  draft expire; terminal status par incoming preview scrub.
- **Send:** recipient JID queue mein record nahi hota — send ke waqt
  `wacli.db` se naam (exact) ya `chat_hash` match kar ke sirf memory
  mein resolve hota hai, duplicate naam par helper ruk jata hai.
  `--to` sirf usi send ke liye hai, output se redact ho jata hai.
  Bina approve send refuse hota hai; `sending` mark double-send rokta hai.
- **Hadd:** draft agent banata hai (owner door ho to pending TTL par
  expire, reminder nahi), quote-reply send queue se wire nahi, ek
  draft = ek batched alert.
- Test: `cd scripts/whatsapp-approval && python3 -m unittest
  test_approval_queue` (simulated queue/tiers, fake recipient, pipeline
  dry-run, 8 tests — koi asal message nahi jata).

## 7. Chat delete phone se bhi — `wacli chats delete`

Group leave karne ke baad chat phone ki chat list mein phir bhi nazar aati
hai. Ye command WhatsApp app-state `deleteChat` patch (regular_high,
whatsmeow `appstate.BuildDeleteChat`) bhejti hai — bilkul waisay jaisay
phone par chat delete karne se hota hai. Phone aur saare linked devices
chat ko apni list se hata dete hain, aur local `wacli.db` copy bhi delete
ho jati hai.

```bash
wacli chats delete --chat CHAT [--pick N] [--delete-media] [--json]
```

- `--chat`: naam, number ya seedha JID. JID se wo chat bhi delete hoti hai
  jo local DB mein maujood nahi (masalan group leave + local prune ke baad
  sirf JID bacha ho).
- `--delete-media`: phone gallery/storage se chat ki media bhi delete karo
  (phone par delete karte waqt wala checkbox).
- Message range ka end "abhi" hota hai, is liye poori history cover hoti
  hai. Ye wapas nahi aata — undo nahi hai.
- Sync daemon chal raha ho to command usi ko delegate ho jati hai (daemon
  same build ka hona chahiye, warna `unsupported chat state action
  "delete"` aayega — daemon naye binary se restart karo).
- Note: `chats cleanup` sirf local DB saaf karta hai, phone par asar nahi
  hota. Phone se hatana ho to hamesha `chats delete` use karo.

## Kahin aur clone kar ke continue karna

```bash
git clone https://github.com/nadeemdevapps/wa-agent-cli.git
cd wa-agent-cli
git remote add upstream https://github.com/openclaw/wacli.git  # updates ke liye
pnpm build            # binary dist/wacli (sqlite_fts5 tag ke saath)
./dist/wacli auth --phone <apna-number>   # pair karo, code phone mein daalo
```

Phir:

1. Sync daemon: `scripts/whatsapp-daemon/wacli-sync-daemon.sh start`
   (binary path `WACLI_BIN` se set karo agar `wacli-call-test` naam ki
   copy nahi hai). Hamesha-on chahiye to `wacli-sync.service` mein paths
   badal kar `install-sync-service.sh` chalao.
2. Alert listener: paths/env set kar ke
   `scripts/whatsapp-alert/install-alert-listener.sh`, aur hook script
   apne agent/hook system mein lagao.
3. Verify: daemon `status` mein heartbeat fresh, `connected_state`
   `state=connected` + log mein `connected`;
   test message par debounce ke baad queue mein alert.

Upstream updates: `git fetch upstream && git merge upstream/main`
(conflicts aam tor par `internal/meowcaller` vendoring aur
`scripts/whatsapp-*` ke bahar kam hote hain). Meowcaller bhi vendored
hai, us ke updates alag se vendor karne parte hain (`VENDORED.md` dekho).

## Tests / CI

- Go tests: `pnpm test`; lint: `pnpm lint`; deadcode check vendored
  meowcaller ko exclude karta hai (`.github/workflows` dekho).
- Alert listener simulated DB se test hota hai
  (`scripts/whatsapp-alert/test_wacli_alert_listener.py`, fake numbers):
  quote-reply preview + `quoted` + `time_pkt`, seen-cancel, group aam
  message khamosh, PN/LID mention, group quote-reply (dono tareeqay),
  batch/reply-cancel, session-revoked alert dedupe + re-pair reset.
- Approval queue simulated queue/tiers se test hoti hai
  (`scripts/whatsapp-approval/test_approval_queue.py`): tier resolution,
  alert_only refusal, add/edit/approve/dry-run, bina-approve send
  refusal, reject scrub, expiry, recipient resolve (duplicate/hash).
